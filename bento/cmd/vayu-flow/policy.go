// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2027 The VayuMQ Authors

// Component allow and deny lists, and secrets from files or AWS Secrets Manager.
//
//	VAYU_FLOW_ALLOW=kafka,http_server,mapping   only these components may be used (* matches any text)
//	VAYU_FLOW_DENY=command,subprocess,socket*   these may never be used (wins over ALLOW)
//	VAYU_FLOW_SECRETS=file:/run/secrets,aws:prod/vayu-flow
//	  file:DIR    every file in DIR sets the variable of its name (${NAME} in configs)
//	  aws:ID      a Secrets Manager secret holding a JSON object: each key sets a variable
//
// Secrets never overwrite a variable that is already set, and are never logged.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/warpstreamlabs/bento/public/service"
	"gopkg.in/yaml.v3"
)

func list(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// match: * matches any text, everything else as it is.
func match(pattern, name string) bool {
	ok, err := filepath.Match(strings.ReplaceAll(pattern, "?", "\\?"), name)
	return err == nil && ok
}

// componentNames are every input, output, processor, cache, rate limit, buffer, metrics exporter,
// tracer and scanner this binary has.
func componentNames(env *service.Environment) map[string]bool {
	names := map[string]bool{}
	add := func(name string, _ *service.ConfigView) { names[name] = true }
	env.WalkInputs(add)
	env.WalkOutputs(add)
	env.WalkProcessors(add)
	env.WalkCaches(add)
	env.WalkRateLimits(add)
	env.WalkBuffers(add)
	env.WalkMetrics(add)
	env.WalkTracers(add)
	env.WalkScanners(add)
	return names
}

// The sections data moves through; logger, metrics, tracer and http are the process's own.
var dataSections = []string{"input", "output", "pipeline", "buffer", "input_resources", "output_resources",
	"processor_resources", "cache_resources", "rate_limit_resources"}

// used: the component names the data sections of a config use: map keys that name a component.
// "processors" (also a field name) and "none" (the empty default) never count.
// ponytail: a plugin field named like a component counts as using it; only matters if that
// name is denied.
func used(conf any, names map[string]bool) []string {
	seen := map[string]bool{}
	var walk func(v any, depth int)
	walk = func(v any, depth int) {
		switch t := v.(type) {
		case map[string]any:
			for k, c := range t {
				if depth > 0 && names[k] && k != "processors" && k != "none" {
					seen[k] = true
				}
				walk(c, depth+1)
			}
		case []any:
			for _, c := range t {
				walk(c, depth+1)
			}
		}
	}
	if top, ok := conf.(map[string]any); ok {
		for _, sec := range dataSections {
			if v, ok := top[sec]; ok {
				walk(v, 1)
			}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// refused: the components of `usedNames` the lists don't permit.
func refused(usedNames, allow, deny []string) []string {
	var out []string
	for _, n := range usedNames {
		denied := false
		for _, p := range deny {
			denied = denied || match(p, n)
		}
		allowed := len(allow) == 0
		for _, p := range allow {
			allowed = allowed || match(p, n)
		}
		if denied || !allowed {
			out = append(out, n)
		}
	}
	return out
}

// configFiles: the config and resource files the command line names (-c, --config, -r,
// --resources, and the files or folders after `streams`).
func configFiles(args []string) []string {
	var out []string
	streams := false
	for i := 0; i < len(args); i++ {
		a := args[i]
		if k, v, ok := strings.Cut(a, "="); ok && (k == "-c" || k == "--config" || k == "-r" || k == "--resources") {
			out = append(out, v)
			continue
		}
		switch {
		case a == "-c" || a == "--config" || a == "-r" || a == "--resources":
			if i+1 < len(args) {
				out = append(out, args[i+1])
				i++
			}
		case a == "streams":
			streams = true
		case streams && !strings.HasPrefix(a, "-"):
			out = append(out, a)
		}
	}
	var files []string
	for _, p := range out {
		if st, err := os.Stat(p); err == nil && st.IsDir() {
			filepath.WalkDir(p, func(f string, d os.DirEntry, err error) error {
				if err == nil && !d.IsDir() && (strings.HasSuffix(f, ".yaml") || strings.HasSuffix(f, ".yml")) {
					files = append(files, f)
				}
				return nil
			})
		} else {
			files = append(files, p)
		}
	}
	return files
}

// checkPolicy: nil, or why the configs the command line names may not run.
func checkPolicy(args, allow, deny []string) error {
	if len(allow) == 0 && len(deny) == 0 {
		return nil
	}
	names := componentNames(service.GlobalEnvironment())
	for _, f := range configFiles(args) {
		b, err := os.ReadFile(f)
		if err != nil {
			return fmt.Errorf("VAYU_FLOW_ALLOW / VAYU_FLOW_DENY: %w", err)
		}
		var conf any
		if err := yaml.Unmarshal(b, &conf); err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		if bad := refused(used(conf, names), allow, deny); len(bad) > 0 {
			return fmt.Errorf("%s: components not allowed here (VAYU_FLOW_ALLOW / VAYU_FLOW_DENY): %s", f, strings.Join(bad, ", "))
		}
	}
	return nil
}

func setIfUnset(name, value string) {
	if _, ok := os.LookupEnv(name); !ok {
		os.Setenv(name, value)
	}
}

func loadSecrets(sources []string) error {
	for _, s := range sources {
		kind, arg, _ := strings.Cut(s, ":")
		switch kind {
		case "file":
			entries, err := os.ReadDir(arg)
			if err != nil {
				return fmt.Errorf("VAYU_FLOW_SECRETS %s: %w", s, err)
			}
			for _, e := range entries {
				if e.IsDir() || strings.HasPrefix(e.Name(), ".") {
					continue
				}
				b, err := os.ReadFile(filepath.Join(arg, e.Name()))
				if err != nil {
					return fmt.Errorf("VAYU_FLOW_SECRETS %s: %w", s, err)
				}
				setIfUnset(e.Name(), strings.TrimRight(string(b), "\r\n"))
			}
		case "aws":
			ctx := context.Background()
			cfg, err := config.LoadDefaultConfig(ctx)
			if err != nil {
				return fmt.Errorf("VAYU_FLOW_SECRETS %s: %w", s, err)
			}
			out, err := secretsmanager.NewFromConfig(cfg).GetSecretValue(ctx, &secretsmanager.GetSecretValueInput{SecretId: &arg})
			if err != nil {
				return fmt.Errorf("VAYU_FLOW_SECRETS %s: %w", s, err)
			}
			var kv map[string]any
			if out.SecretString == nil || json.Unmarshal([]byte(*out.SecretString), &kv) != nil {
				return fmt.Errorf("VAYU_FLOW_SECRETS %s: the secret must be a JSON object", s)
			}
			for k, v := range kv {
				if str, ok := v.(string); ok {
					setIfUnset(k, str)
				} else {
					setIfUnset(k, fmt.Sprint(v))
				}
			}
		default:
			return fmt.Errorf("VAYU_FLOW_SECRETS %s: use file:DIR or aws:SECRET_ID", s)
		}
	}
	return nil
}
