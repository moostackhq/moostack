package deployfile_test

import (
	"maps"
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/quick"

	"github.com/moostackhq/moostack/internal/deployfile"
	"github.com/moostackhq/moostack/internal/model"
)

func TestWiringInterpolationEscapingAndAllowedFields(t *testing.T) {
	t.Run("interpolates all namespaces across allowed fields and keeps raw fields untouched", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			"Dockerfile":        "FROM scratch\n",
			"report/Dockerfile": "FROM scratch\n",
			deployfile.FileName: `version: "1.0"
project: shop
environment: staging
name: store

secrets:
  STRIPE_KEY: SHOP_STAGING_STRIPE_KEY
  DB_PASS: SHOP_STAGING_DB_PASS
  WEBHOOK_SECRET: SHOP_STAGING_WEBHOOK_SECRET
  RAW_DOLLAR_KEY: "raw/$$literal/${not_interpolated}"

containers:
  web:
    build: .
    port: 8080
    entrypoint: ["/bin/app", "--env=${environment}", "--project=${project}", "--name=${name}"]
    command: ["--url", "https://${proxy.site.host}", "--price", "$$9.99", "--escaped", "$${environment}", "--dollar", "$PORT"]
    pre_start:
      entrypoint: ["bin/migrate", "--host=${proxy.custom.host}"]
      command: ["--app", "${project}/${environment}/${name}"]
    healthcheck:
      path: /ready/${environment}
      host: ${proxy.site.host}
    env:
      APP_ENV: ${environment}
      APP_ID: ${project}/${environment}/${name}
      PUBLIC_URL: https://${proxy.site.host}
      CUSTOM_URL: https://${proxy.custom.host}
      PRICE_SAMPLE: "$$9.99"
      ESCAPED_EXPR: "$${secrets.NOT_A_SECRET}"
      DOUBLE_ESCAPED: "$$$${name}"
      DOLLAR_BEFORE_REF: "$$${name}"
      THREE_DOLLARS: "$$$"
      BCRYPT: "$2a$10$abc$def"
      TRAILING_DOLLAR: "end$"
      ESCAPED_UNCLOSED: "$${unclosed"
      RAW_FLOAT: 1.0
      RAW_BOOL_WORD: yes
      RAW_HEX: 0x10
      EMPTY_STR: ""
      DROPPED_VAR: null
      DATABASE_URL: postgres://shop:${secrets.DB_PASS}@db.internal:5432/shop_${environment}
      STRIPE_KEY: ${secrets.STRIPE_KEY}
      WEBHOOK_URL: https://${proxy.site.host}/api/webhooks?token=${secrets.WEBHOOK_SECRET}
      SENTRY_DSN: ${secrets.SENTRY_DSN}
      RAW_KEY_REF: ${secrets.RAW_DOLLAR_KEY}
      SPLIT_TEST: "arg with spaces ${environment}"

  hc-cmd:
    image: alpine:3
    healthcheck:
      command:
        - curl
        - -fsS
        - https://${proxy.site.host}/ready/${name}

cron:
  cleanup:
    from: web
    schedule: "0 3 * * *"
    entrypoint: ["bin/cleanup", "--env", "${environment}"]
    command: ["https://${proxy.site.host}/cleanup"]
    env:
      DROPPED_BY_CRON: null
      STRIPE_KEY: null

  health-ping:
    build: ./report
    schedule: "*/5 * * * *"
    command: [-fsS, "https://${proxy.site.host}/ready/${environment}"]

proxy:
  site:
    default_host: true
    to: web
  custom:
    host: custom.example.com
    to: web
`,
		})

		spec, err := deployfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}

		wantSecrets := []deployfile.SecretRef{
			{Name: "DB_PASS", StoreKey: "SHOP_STAGING_DB_PASS"},
			{Name: "RAW_DOLLAR_KEY", StoreKey: "raw/$$literal/${not_interpolated}"},
			{Name: "SENTRY_DSN", StoreKey: "SENTRY_DSN"},
			{Name: "STRIPE_KEY", StoreKey: "SHOP_STAGING_STRIPE_KEY"},
			{Name: "WEBHOOK_SECRET", StoreKey: "SHOP_STAGING_WEBHOOK_SECRET"},
		}
		if !slices.Equal(spec.Secrets, wantSecrets) {
			t.Fatalf("Secrets =\n%+v\nwant\n%+v", spec.Secrets, wantSecrets)
		}

		checkApp, err := spec.AppForCheck(map[string]string{"web": "img/web:1"}, map[string]string{"health-ping": "img/ping:1"})
		if err != nil {
			t.Fatalf("AppForCheck: %v", err)
		}
		webCheck := checkApp.Containers[1]
		if webCheck.Name != "web" || webCheck.Image != "img/web:1" {
			t.Fatalf("webCheck = %+v", webCheck)
		}
		if webCheck.Healthcheck.Host != "" || webCheck.Healthcheck.Path != "/ready/staging" {
			t.Errorf("offline web healthcheck = %+v, want empty host and /ready/staging", webCheck.Healthcheck)
		}
		if v := webCheck.Env["WEBHOOK_URL"]; !v.Secret || v.Value != "" {
			t.Errorf("offline WEBHOOK_URL = %+v, want {Secret: true}", v)
		}
		if _, exists := webCheck.Env["DROPPED_VAR"]; exists {
			t.Errorf("DROPPED_VAR should be unset by null")
		}
		if checkApp.Cron[0].Image != "img/web:1" || checkApp.Cron[1].Image != "img/ping:1" {
			t.Errorf("cron images = %q, %q; want img/web:1, img/ping:1", checkApp.Cron[0].Image, checkApp.Cron[1].Image)
		}

		if _, err := spec.Resolve(deployfile.ResolveInput{Domain: ""}); err == nil ||
			!strings.Contains(err.Error(), "mooctl cluster domain") ||
			!strings.Contains(err.Error(), `${proxy.site.host}`) {
			t.Errorf("Resolve without domain = %v, want missing cluster domain refusal", err)
		}

		preUnlock, err := spec.Resolve(deployfile.ResolveInput{
			Domain:          "c1.example.com",
			ContainerImages: map[string]string{"web": "img/web:1"},
			CronImages:      map[string]string{"health-ping": "img/ping:1"},
		})
		if err != nil {
			t.Fatalf("Resolve pre-unlock: %v", err)
		}
		webPre := preUnlock.Containers[1]
		if webPre.Healthcheck.Host != "store-site.c1.example.com" {
			t.Errorf("pre-unlock healthcheck host = %q, want store-site.c1.example.com", webPre.Healthcheck.Host)
		}
		if v := webPre.Env["WEBHOOK_URL"]; !v.Secret || v.Value != "" {
			t.Errorf("pre-unlock WEBHOOK_URL = %+v, want empty value with Secret=true", v)
		}
		if got, want := webPre.Command, []string{"--url", "https://store-site.c1.example.com", "--price", "$9.99", "--escaped", "${environment}", "--dollar", "$PORT"}; !slices.Equal(got, want) {
			t.Errorf("web command = %q, want %q", got, want)
		}
		if got, want := webPre.Entrypoint, []string{"/bin/app", "--env=staging", "--project=shop", "--name=store"}; !slices.Equal(got, want) {
			t.Errorf("web entrypoint = %q, want %q", got, want)
		}
		if got, want := webPre.PreStart.Entrypoint, []string{"bin/migrate", "--host=custom.example.com"}; !slices.Equal(got, want) {
			t.Errorf("pre_start entrypoint = %q, want %q", got, want)
		}
		if got, want := webPre.PreStart.Command, []string{"--app", "shop/staging/store"}; !slices.Equal(got, want) {
			t.Errorf("pre_start command = %q, want %q", got, want)
		}
		if got, want := preUnlock.Containers[0].Healthcheck.Command, []string{"curl", "-fsS", "https://store-site.c1.example.com/ready/store"}; !slices.Equal(got, want) {
			t.Errorf("hc-cmd healthcheck command = %q, want %q", got, want)
		}
		if got, want := preUnlock.Cron[1].Command, []string{"-fsS", "https://store-site.c1.example.com/ready/staging"}; !slices.Equal(got, want) {
			t.Errorf("health-ping command = %q, want %q", got, want)
		}

		resolved, err := spec.Resolve(deployfile.ResolveInput{
			Domain:          "c1.example.com",
			ContainerImages: map[string]string{"web": "img/web:1"},
			CronImages:      map[string]string{"health-ping": "img/ping:1"},
			Secrets: map[string]string{
				"SHOP_STAGING_DB_PASS":                "p@ss$${word}${secrets.SENTRY_DSN}",
				"SHOP_STAGING_STRIPE_KEY":             "sk_test_123",
				"SHOP_STAGING_WEBHOOK_SECRET":         "whsec_${environment}$$1",
				"SENTRY_DSN":                          "",
				"raw/$$literal/${not_interpolated}":   "rawval",
			},
		})
		if err != nil {
			t.Fatalf("Resolve post-unlock: %v", err)
		}
		wantEnv := map[string]model.Value{
			"APP_ENV":           {Value: "staging"},
			"APP_ID":            {Value: "shop/staging/store"},
			"PUBLIC_URL":        {Value: "https://store-site.c1.example.com"},
			"CUSTOM_URL":        {Value: "https://custom.example.com"},
			"PRICE_SAMPLE":      {Value: "$9.99"},
			"ESCAPED_EXPR":      {Value: "${secrets.NOT_A_SECRET}"},
			"DOUBLE_ESCAPED":    {Value: "$${name}"},
			"DOLLAR_BEFORE_REF": {Value: "$store"},
			"THREE_DOLLARS":     {Value: "$$"},
			"BCRYPT":            {Value: "$2a$10$abc$def"},
			"TRAILING_DOLLAR":   {Value: "end$"},
			"ESCAPED_UNCLOSED":  {Value: "${unclosed"},
			"RAW_FLOAT":         {Value: "1.0"},
			"RAW_BOOL_WORD":     {Value: "yes"},
			"RAW_HEX":           {Value: "0x10"},
			"EMPTY_STR":         {Value: ""},
			"DATABASE_URL":      {Value: "postgres://shop:p@ss$${word}${secrets.SENTRY_DSN}@db.internal:5432/shop_staging", Secret: true},
			"STRIPE_KEY":        {Value: "sk_test_123", Secret: true},
			"WEBHOOK_URL":       {Value: "https://store-site.c1.example.com/api/webhooks?token=whsec_${environment}$$1", Secret: true},
			"SENTRY_DSN":        {Value: "", Secret: true},
			"RAW_KEY_REF":       {Value: "rawval", Secret: true},
			"SPLIT_TEST":        {Value: "arg with spaces staging"},
		}
		if got := resolved.Containers[1].Env; !maps.Equal(got, wantEnv) {
			t.Errorf("web env mismatch:\ngot  %+v\nwant %+v", got, wantEnv)
		}
		cleanupCron := resolved.Cron[0]
		if _, hasStripe := cleanupCron.Env["STRIPE_KEY"]; hasStripe {
			t.Errorf("cleanup cron should have unset STRIPE_KEY")
		}
		if got := cleanupCron.Env["WEBHOOK_URL"]; got != wantEnv["WEBHOOK_URL"] {
			t.Errorf("cleanup cron inherited WEBHOOK_URL = %+v, want %+v", got, wantEnv["WEBHOOK_URL"])
		}
		if got, want := cleanupCron.Entrypoint, []string{"bin/cleanup", "--env", "staging"}; !slices.Equal(got, want) {
			t.Errorf("cleanup entrypoint = %q, want %q", got, want)
		}
		if got, want := cleanupCron.Command, []string{"https://store-site.c1.example.com/cleanup"}; !slices.Equal(got, want) {
			t.Errorf("cleanup command = %q, want %q", got, want)
		}
	})

	t.Run("post-merge evaluation and unused secret refusal across environments", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: `project: shop
environment: staging
name: store
secrets:
  STRIPE_KEY: SHOP_STAGING_STRIPE_KEY
  STAGING_SEED_TOKEN: SHOP_STAGING_SEED_TOKEN
containers:
  web:
    image: nginx:1
    port: 80
    env:
      APP_ENV: ${environment}
      PUBLIC_URL: https://${proxy.site.host}
      STRIPE_KEY: ${secrets.STRIPE_KEY}
      DEBUG_BANNER: staging
cron:
  staging-seed:
    from: web
    schedule: "0 6 * * *"
    command: [bin/seed]
    env:
      SEED_TOKEN: ${secrets.STAGING_SEED_TOKEN}
proxy:
  site:
    default_host: true
    to: web
`,
			"deploy.prod.yaml": `environment: prod
secrets:
  STRIPE_KEY: SHOP_PROD_STRIPE_KEY
  STAGING_SEED_TOKEN: null
containers:
  web:
    env:
      DEBUG_BANNER: null
cron:
  staging-seed: null
proxy:
  site:
    default_host: null
    host: shop.example.com
`,
			"deploy.forgot.yaml": `environment: prod
secrets:
  STRIPE_KEY: SHOP_PROD_STRIPE_KEY
cron:
  staging-seed: null
`,
			"deploy.typo.yaml": `environment: prod
secrets:
  STRIPE_KYE: SHOP_PROD_STRIPE_KEY
`,
			"deploy.unsetenv.yaml": `environment: prod
containers:
  web:
    env:
      STRIPE_KEY: null
cron:
  staging-seed: null
`,
		})

		prod, err := deployfile.Read(dir, "prod")
		if err != nil {
			t.Fatalf("Read(prod): %v", err)
		}
		wantSecrets := []deployfile.SecretRef{{Name: "STRIPE_KEY", StoreKey: "SHOP_PROD_STRIPE_KEY"}}
		if !slices.Equal(prod.Secrets, wantSecrets) {
			t.Errorf("prod secrets = %+v, want %+v", prod.Secrets, wantSecrets)
		}
		app, err := prod.Resolve(deployfile.ResolveInput{
			Secrets: map[string]string{"SHOP_PROD_STRIPE_KEY": "sk_live_1"},
		})
		if err != nil {
			t.Fatalf("Resolve(prod) without domain (site is now custom host): %v", err)
		}
		wantEnv := map[string]model.Value{
			"APP_ENV":    {Value: "prod"},
			"PUBLIC_URL": {Value: "https://shop.example.com"},
			"STRIPE_KEY": {Value: "sk_live_1", Secret: true},
		}
		if !maps.Equal(app.Containers[0].Env, wantEnv) {
			t.Errorf("prod env = %+v, want %+v", app.Containers[0].Env, wantEnv)
		}

		for envName, wantSub := range map[string]string{
			"forgot":   "secrets: STAGING_SEED_TOKEN: not referenced by any container or cron job",
			"typo":     "secrets: STRIPE_KYE: not referenced by any container or cron job",
			"unsetenv": "secrets: STAGING_SEED_TOKEN: not referenced by any container or cron job",
		} {
			if _, err := deployfile.Read(dir, envName); err == nil || !strings.Contains(err.Error(), wantSub) {
				t.Errorf("Read(%s) = %v, want %q", envName, err, wantSub)
			}
		}
	})

	t.Run("YAML flow-sequence quoting vs unquoted flow sequence", func(t *testing.T) {
		quoted := appDir(t, "name: shop\ncontainers: {web: {image: nginx, port: 80}}\ncron: {ping: {image: curl, schedule: '*/5 * * * *', command: [-fsS, \"https://${proxy.site.host}/ready\"]}}\nproxy: {site: {host: shop.example.com, to: web}}\n")
		spec, err := deployfile.Read(quoted, "")
		if err != nil {
			t.Fatalf("quoted flow sequence failed: %v", err)
		}
		app, err := spec.Resolve(deployfile.ResolveInput{})
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		if got, want := app.Cron[0].Command, []string{"-fsS", "https://shop.example.com/ready"}; !slices.Equal(got, want) {
			t.Errorf("command = %q, want %q", got, want)
		}

		block := appDir(t, "name: shop\ncontainers: {web: {image: nginx, port: 80}}\ncron:\n  ping:\n    image: curl\n    schedule: '*/5 * * * *'\n    command:\n      - -fsS\n      - https://${proxy.site.host}/ready\nproxy: {site: {host: shop.example.com, to: web}}\n")
		specBlock, err := deployfile.Read(block, "")
		if err != nil {
			t.Fatalf("block sequence failed: %v", err)
		}
		appBlock, err := specBlock.Resolve(deployfile.ResolveInput{})
		if err != nil {
			t.Fatalf("Resolve(block): %v", err)
		}
		if got, want := appBlock.Cron[0].Command, []string{"-fsS", "https://shop.example.com/ready"}; !slices.Equal(got, want) {
			t.Errorf("block command = %q, want %q", got, want)
		}

		unquoted := appDir(t, "name: shop\ncontainers: {web: {image: nginx, port: 80}}\ncron: {ping: {image: curl, schedule: '*/5 * * * *', command: [-fsS, https://${proxy.site.host}/ready]}}\nproxy: {site: {host: shop.example.com, to: web}}\n")
		if _, err := deployfile.Read(unquoted, ""); err == nil {
			t.Errorf("unquoted flow sequence with ${...} unexpectedly succeeded")
		}
	})
}

func TestWiringRefusesSyntaxUnknownNamespacesAndSecretsOutsideEnv(t *testing.T) {
	const base = "name: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n"
	const withRoute = "proxy:\n  site: {host: shop.example.com, to: web}\n"

	for name, tc := range map[string]struct {
		yaml string
		want string
	}{
		"unclosed": {
			base + "    env: {A: '${environment'}\n",
			`containers: web: env: A: unclosed "${"`,
		},
		"empty": {
			base + "    env: {A: '${}'}\n",
			`containers: web: env: A: empty "${}"`,
		},
		"whitespace inside": {
			base + "    env: {A: '${ environment }'}\n",
			`containers: web: env: A: invalid reference "${ environment }"`,
		},
		"leading dot": {
			base + "    env: {A: '${.environment}'}\n",
			`containers: web: env: A: invalid reference "${.environment}"`,
		},
		"trailing dot": {
			base + "    env: {A: '${environment.}'}\n",
			`containers: web: env: A: invalid reference "${environment.}"`,
		},
		"double dot": {
			base + "    env: {A: '${proxy..host}'}\n",
			`containers: web: env: A: invalid reference "${proxy..host}"`,
		},
		"nested brace": {
			base + "    env: {A: '${foo{bar}}'}\n",
			`containers: web: env: A: invalid reference "${foo{bar}"`,
		},
		"control char in ref": {
			base + "    env: {A: \"${bad\\e[31m}\"}\n",
			`containers: web: env: A: invalid reference`,
		},
		"unknown databases namespace": {
			base + "    env: {A: '${databases.main.url}'}\n",
			`containers: web: env: A: unknown reference "${databases.main.url}"`,
		},
		"unknown resources namespace": {
			base + "    env: {A: '${resources.cache.host}'}\n",
			`containers: web: env: A: unknown reference "${resources.cache.host}"`,
		},
		"unknown namespace": {
			base + "    env: {A: '${other.thing}'}\n",
			`containers: web: env: A: unknown reference "${other.thing}"`,
		},
		"project with subkey": {
			base + "    env: {A: '${project.sub}'}\n",
			`containers: web: env: A: unknown reference "${project.sub}"`,
		},
		"environment with subkey": {
			base + "    env: {A: '${environment.sub}'}\n",
			`containers: web: env: A: unknown reference "${environment.sub}"`,
		},
		"name with subkey": {
			base + "    env: {A: '${name.sub}'}\n",
			`containers: web: env: A: unknown reference "${name.sub}"`,
		},
		"secrets bare": {
			base + "    env: {A: '${secrets}'}\n",
			`containers: web: env: A: invalid reference "${secrets}"`,
		},
		"secrets extra segment": {
			base + "    env: {A: '${secrets.A.B}'}\n",
			`containers: web: env: A: invalid reference "${secrets.A.B}"`,
		},
		"secrets bad name": {
			base + "    env: {A: '${secrets.1BAD}'}\n",
			`containers: web: env: A: invalid reference "${secrets.1BAD}"`,
		},
		"secrets hyphen name": {
			base + "    env: {A: '${secrets.BAD-NAME}'}\n",
			`containers: web: env: A: invalid reference "${secrets.BAD-NAME}"`,
		},
		"proxy bare": {
			base + "    env: {A: '${proxy}'}\n",
			`containers: web: env: A: invalid reference "${proxy}"`,
		},
		"proxy two segments": {
			base + "    env: {A: '${proxy.site}'}\n" + withRoute,
			`containers: web: env: A: invalid reference "${proxy.site}"`,
		},
		"proxy bad route name": {
			base + "    env: {A: '${proxy.BAD.host}'}\n" + withRoute,
			`containers: web: env: A: invalid reference "${proxy.BAD.host}"`,
		},
		"proxy unknown output": {
			base + "    env: {A: '${proxy.site.port}'}\n" + withRoute,
			`containers: web: env: A: unknown reference "${proxy.site.port}"`,
		},
		"proxy missing route": {
			base + "    env: {A: '${proxy.missing.host}'}\n" + withRoute,
			`containers: web: env: A: unknown route "missing" in "${proxy.missing.host}"`,
		},
		"secret in container entrypoint": {
			base + "    entrypoint: ['${secrets.KEY}']\n",
			`containers: web: entrypoint: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in container command": {
			base + "    command: ['--token=${secrets.KEY}']\n",
			`containers: web: command: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in pre_start entrypoint": {
			base + "    pre_start: {entrypoint: ['${secrets.KEY}']}\n",
			`containers: web: pre_start: entrypoint: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in pre_start command": {
			base + "    pre_start: {command: ['${secrets.KEY}']}\n",
			`containers: web: pre_start: command: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in healthcheck path": {
			base + "    healthcheck: {path: '/up/${secrets.KEY}'}\n",
			`containers: web: healthcheck: path: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in healthcheck shorthand path": {
			base + "    healthcheck: '/up/${secrets.KEY}'\n",
			`containers: web: healthcheck: path: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in healthcheck host": {
			base + "    healthcheck: {path: /up, host: '${secrets.KEY}'}\n",
			`containers: web: healthcheck: host: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in healthcheck command": {
			base + "    healthcheck: {command: ['check', '${secrets.KEY}']}\n",
			`containers: web: healthcheck: command: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in cron entrypoint": {
			base + "cron: {job: {image: alpine, schedule: '0 3 * * *', entrypoint: ['${secrets.KEY}']}}\n",
			`cron: job: entrypoint: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret in cron command": {
			base + "cron: {job: {image: alpine, schedule: '0 3 * * *', command: ['${secrets.KEY}']}}\n",
			`cron: job: command: "${secrets.KEY}": secrets can only be referenced in env values`,
		},
		"secret map in cron env": {
			base + "cron: {job: {image: alpine, schedule: '0 3 * * *', env: {K: {secret: MY_KEY}}}}\n",
			`cron: job: env: K: use "${secrets.MY_KEY}" instead of {secret: MY_KEY}`,
		},
		"other map in cron env": {
			base + "cron: {job: {image: alpine, schedule: '0 3 * * *', env: {K: {other: 1}}}}\n",
			`cron: job: env: K: give a scalar value; use "${secrets.NAME}" for secrets`,
		},
		"healthcheck host with command and default_host ref": {
			base + "    healthcheck: {command: [true], host: '${proxy.site.host}'}\nproxy: {site: {default_host: true, to: web}}\n",
			`containers: web: healthcheck: host: only an HTTP healthcheck with path takes a host`,
		},
		"healthcheck path that is only default_host ref": {
			base + "    healthcheck: {path: '${proxy.site.host}'}\nproxy: {site: {default_host: true, to: web}}\n",
			`containers: web: healthcheck: path:`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := deployfile.Read(appDir(t, tc.yaml), "")
			if err == nil {
				t.Fatalf("Read succeeded, want error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("Read = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}

func TestTwoPhaseResolveDomainChecksHealthcheckHostAndMissingSecrets(t *testing.T) {
	t.Run("mixed default_host and secret env refuses without domain even when Secrets is nil", func(t *testing.T) {
		dir := appDir(t, `name: shop
containers:
  web:
    image: nginx:1
    port: 80
    env:
      WEBHOOK: "https://${proxy.site.host}/hook?token=${secrets.TOKEN}"
proxy:
  site:
    default_host: true
    to: web
`)
		spec, err := deployfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if _, err := spec.AppForCheck(nil, nil); err != nil {
			t.Fatalf("AppForCheck: %v", err)
		}
		_, err = spec.Resolve(deployfile.ResolveInput{Domain: "", Secrets: nil})
		if err == nil || !strings.Contains(err.Error(), `containers: web: env: WEBHOOK: "${proxy.site.host}" needs a cluster domain; set one with mooctl cluster domain`) {
			t.Fatalf("Resolve(Domain=\"\", Secrets=nil) = %v, want missing domain refusal naming WEBHOOK", err)
		}
		pre, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com", Secrets: nil})
		if err != nil {
			t.Fatalf("Resolve pre-unlock: %v", err)
		}
		if got := pre.Containers[0].Env["WEBHOOK"]; !got.Secret || got.Value != "" {
			t.Errorf("pre-unlock WEBHOOK = %+v, want {Secret: true}", got)
		}
		if _, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com", Secrets: map[string]string{}}); err == nil || !strings.Contains(err.Error(), `missing secret "TOKEN"`) {
			t.Errorf("Resolve with missing secret = %v, want missing secret error", err)
		}
		post, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com", Secrets: map[string]string{"TOKEN": "s3cr3t"}})
		if err != nil {
			t.Fatalf("Resolve post-unlock: %v", err)
		}
		if got, want := post.Containers[0].Env["WEBHOOK"], (model.Value{Value: "https://shop-site.c1.example.com/hook?token=s3cr3t", Secret: true}); got != want {
			t.Errorf("post-unlock WEBHOOK = %+v, want %+v", got, want)
		}
	})

	t.Run("unwired default_host route succeeds in Resolve when Domain is empty", func(t *testing.T) {
		dir := appDir(t, `name: shop
containers:
  web:
    image: nginx:1
    port: 80
proxy:
  site:
    default_host: true
    to: web
`)
		spec, err := deployfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		app, err := spec.Resolve(deployfile.ResolveInput{Domain: ""})
		if err != nil {
			t.Fatalf("Resolve(Domain=\"\") for unwired default_host = %v, want nil", err)
		}
		if app.Domain != "" || len(app.Routes) != 1 || !app.Routes[0].DefaultHost {
			t.Errorf("app = %+v", app)
		}
	})

	t.Run("malformed healthcheck.host template with default_host passes offline Read/AppForCheck and fails Resolve", func(t *testing.T) {
		dir := appDir(t, `name: shop
containers:
  web:
    image: nginx:1
    port: 80
    healthcheck:
      path: /up
      host: "https://${proxy.site.host}"
proxy:
  site:
    default_host: true
    to: web
`)
		spec, err := deployfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		checkApp, err := spec.AppForCheck(nil, nil)
		if err != nil {
			t.Fatalf("AppForCheck: %v", err)
		}
		if checkApp.Containers[0].Healthcheck.Host != "" {
			t.Errorf("offline healthcheck host = %q, want empty", checkApp.Containers[0].Healthcheck.Host)
		}
		if _, err := spec.Resolve(deployfile.ResolveInput{Domain: ""}); err == nil || !strings.Contains(err.Error(), "containers: web: healthcheck: host:") || !strings.Contains(err.Error(), "mooctl cluster domain") {
			t.Errorf("Resolve without domain = %v, want missing domain error on healthcheck: host", err)
		}
		if _, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com"}); err == nil || !strings.Contains(err.Error(), `containers: web: healthcheck: host: "https://shop-site.c1.example.com" isn't a host name`) {
			t.Errorf("Resolve with domain = %v, want CheckHost refusal", err)
		}
	})

	t.Run("default_host wired into entrypoint[0], healthcheck.path, pre_start, and cron fails Resolve without domain", func(t *testing.T) {
		for name, tc := range map[string]struct {
			yaml      string
			wantField string
		}{
			"container entrypoint": {
				"name: shop\ncontainers: {web: {image: nginx, port: 80, entrypoint: ['${proxy.site.host}']}}\nproxy: {site: {default_host: true, to: web}}\n",
				"containers: web: entrypoint:",
			},
			"container healthcheck path": {
				"name: shop\ncontainers: {web: {image: nginx, port: 80, healthcheck: {path: '/check/${proxy.site.host}'}}}\nproxy: {site: {default_host: true, to: web}}\n",
				"containers: web: healthcheck: path:",
			},
			"pre_start command": {
				"name: shop\ncontainers: {web: {image: nginx, port: 80, pre_start: {command: ['--url', 'https://${proxy.site.host}']}}}\nproxy: {site: {default_host: true, to: web}}\n",
				"containers: web: pre_start: command:",
			},
			"cron env": {
				"name: shop\ncontainers: {web: {image: nginx, port: 80}}\ncron: {ping: {image: curl, schedule: '0 3 * * *', env: {URL: 'https://${proxy.site.host}'}}}\nproxy: {site: {default_host: true, to: web}}\n",
				"cron: ping: env: URL:",
			},
			"cron command": {
				"name: shop\ncontainers: {web: {image: nginx, port: 80}}\ncron: {ping: {image: curl, schedule: '0 3 * * *', command: ['https://${proxy.site.host}']}}\nproxy: {site: {default_host: true, to: web}}\n",
				"cron: ping: command:",
			},
		} {
			t.Run(name, func(t *testing.T) {
				spec, err := deployfile.Read(appDir(t, tc.yaml), "")
				if err != nil {
					t.Fatalf("Read: %v", err)
				}
				if _, err := spec.AppForCheck(nil, nil); err != nil {
					t.Fatalf("AppForCheck: %v", err)
				}
				if _, err := spec.Resolve(deployfile.ResolveInput{Domain: ""}); err == nil || !strings.Contains(err.Error(), tc.wantField) || !strings.Contains(err.Error(), "mooctl cluster domain") {
					t.Errorf("Resolve without domain = %v, want %q and mooctl cluster domain", err, tc.wantField)
				}
				if _, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com"}); err != nil {
					t.Errorf("Resolve with domain = %v, want nil", err)
				}
			})
		}
	})

	t.Run("shared store key across two logical secret names and mutation isolation across Resolve calls", func(t *testing.T) {
		dir := appDir(t, `name: shop
secrets:
  A: SHARED_KEY
  B: SHARED_KEY
containers:
  web:
    image: nginx:1
    env:
      FIRST: "${secrets.A}"
      SECOND: "prefix-${secrets.B}"
`)
		spec, err := deployfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		wantRefs := []deployfile.SecretRef{
			{Name: "A", StoreKey: "SHARED_KEY"},
			{Name: "B", StoreKey: "SHARED_KEY"},
		}
		if !slices.Equal(spec.Secrets, wantRefs) {
			t.Fatalf("Secrets = %+v, want %+v", spec.Secrets, wantRefs)
		}
		first, err := spec.Resolve(deployfile.ResolveInput{Secrets: map[string]string{"SHARED_KEY": "val1"}})
		if err != nil {
			t.Fatalf("first Resolve: %v", err)
		}
		first.Containers[0].Env["FIRST"] = model.Value{Value: "tampered"}
		second, err := spec.Resolve(deployfile.ResolveInput{Secrets: map[string]string{"SHARED_KEY": "val2"}})
		if err != nil {
			t.Fatalf("second Resolve: %v", err)
		}
		wantEnv := map[string]model.Value{
			"FIRST":  {Value: "val2", Secret: true},
			"SECOND": {Value: "prefix-val2", Secret: true},
		}
		if !reflect.DeepEqual(second.Containers[0].Env, wantEnv) {
			t.Errorf("second env = %+v, want %+v", second.Containers[0].Env, wantEnv)
		}
	})
}

func TestSafeExprSanitizesControlCharsAndCapsLength(t *testing.T) {
	t.Run("escapes control chars and ANSI sequences in invalid reference errors", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      A: \"${bad\\x1b[31m\\nline}\"\n",
		})
		_, err := deployfile.Read(dir, "")
		if err == nil {
			t.Fatal("Read accepted invalid reference with control chars")
		}
		if strings.ContainsAny(err.Error(), "\x1b\n\r") {
			t.Fatalf("error leaked raw control characters: %q", err.Error())
		}
		if !strings.Contains(err.Error(), `\x1b`) || !strings.Contains(err.Error(), `\n`) {
			t.Errorf("error = %q, want escaped control sequences", err.Error())
		}
	})

	t.Run("caps long invalid reference errors at 200 chars", func(t *testing.T) {
		longRef := "${" + strings.Repeat("a", 400) + "}"
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      A: " + yamlQuote(longRef) + "\n",
		})
		_, err := deployfile.Read(dir, "")
		if err == nil {
			t.Fatal("Read accepted oversized invalid reference")
		}
		if !strings.Contains(err.Error(), strings.Repeat("a", 200)) {
			t.Errorf("error = %q, want 200-char prefix", err.Error())
		}
		if strings.Contains(err.Error(), strings.Repeat("a", 201)) {
			t.Errorf("error exceeded 200-char cap: %q", err.Error())
		}
	})
}

func TestPerFileValidationContainersAndSecretsAcrossMerge(t *testing.T) {
	t.Run("refuses secret map in base containers env even when overridden by environment file", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      TOKEN: {secret: MY_KEY}\n",
			"deploy.prod.yaml":  "containers:\n  web:\n    env:\n      TOKEN: plain\n",
		})
		_, err := deployfile.Read(dir, "prod")
		if err == nil || !strings.Contains(err.Error(), deployfile.FileName) || !strings.Contains(err.Error(), "${secrets.MY_KEY}") {
			t.Fatalf("Read = %v, want %s legacy secret migration error", err, deployfile.FileName)
		}
	})

	t.Run("refuses invalid key in base secrets map even when cleared to null in environment file", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  BAD-KEY: STORE_KEY\ncontainers:\n  web:\n    image: nginx:1\n",
			"deploy.prod.yaml":  "secrets:\n  BAD-KEY: null\n",
		})
		_, err := deployfile.Read(dir, "prod")
		if err == nil || !strings.Contains(err.Error(), deployfile.FileName) || !strings.Contains(err.Error(), "BAD-KEY") {
			t.Fatalf("Read = %v, want %s invalid secrets key error", err, deployfile.FileName)
		}
	})

	t.Run("refuses invalid secrets key with null value in single file", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  BAD-KEY: null\ncontainers:\n  web:\n    image: nginx:1\n",
		})
		_, err := deployfile.Read(dir, "")
		if err == nil || !strings.Contains(err.Error(), "BAD-KEY") {
			t.Fatalf("Read = %v, want invalid secrets key error", err)
		}
	})
}

func TestSecretsMapStrictTypingRawFieldsAndEdgeCases(t *testing.T) {
	t.Run("secrets and env strict typing and cycle refusals", func(t *testing.T) {
		cases := map[string]struct {
			base string
			want string
		}{
			"secrets bool value": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  A: true\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!bool into a secret store key",
			},
			"secrets float value": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  A: 1.5\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!float into a secret store key",
			},
			"secrets seq value": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  A: [x]\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!seq into a secret store key",
			},
			"secrets map value": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  A: {k: v}\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!map into a secret store key",
			},
			"secrets bool key": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  true: X\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!bool into a field name",
			},
			"secrets int key": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  123: X\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!int into a field name",
			},
			"secrets duplicate key": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  A: X\n  A: Y\ncontainers: {web: {image: nginx:1}}\n",
				want: "the key A is given twice",
			},
			"secrets alias to int": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets:\n  A: &n 42\n  B: *n\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!int into a secret store key",
			},
			"secrets cyclic map": {
				base: "project: acme\nenvironment: main\nname: shop\nsecrets: &s\n  A: *s\ncontainers: {web: {image: nginx:1}}\n",
				want: "cannot unmarshal !!map into a secret store key",
			},
			"container env bool key": {
				base: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      true: x\n",
				want: "cannot unmarshal !!bool into a field name",
			},
			"container env duplicate key": {
				base: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      A: x\n      A: y\n",
				want: "the key A is given twice",
			},
			"container env cyclic map": {
				base: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    env: &e\n      A: *e\n",
				want: `give a scalar value; use "${secrets.NAME}" for secrets`,
			},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				dir := appFiles(t, map[string]string{deployfile.FileName: tc.base})
				if _, err := deployfile.Read(dir, ""); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Read = %v, want substring %q", err, tc.want)
				}
			})
		}
	})

	t.Run("containers env null clears inherited base env", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    env:\n      A: one\n",
			"deploy.prod.yaml":  "containers:\n  web:\n    env: null\n",
		})
		spec, err := deployfile.Read(dir, "prod")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		app, err := spec.Resolve(deployfile.ResolveInput{})
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		if len(app.Containers[0].Env) != 0 {
			t.Errorf("Env = %+v, want empty", app.Containers[0].Env)
		}
	})

	t.Run("raw fields image volumes and build do not interpolate or unescape dollars", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			"dir$$1/Dockerfile": "FROM scratch\n",
			deployfile.FileName: `project: acme
environment: main
name: shop
containers:
  web:
    build: "dir$$1"
    volumes:
      data: "/var/$$data/${project}"
  worker:
    image: "registry.example.com/app:${environment}$$1"
`,
		})
		spec, err := deployfile.Read(dir, "")
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if got := spec.ContainerBuilds["web"].Dockerfile; !strings.HasSuffix(got, "/dir$$1") {
			t.Errorf("build dockerfile = %q, want suffix /dir$$1", got)
		}
		app, err := spec.Resolve(deployfile.ResolveInput{})
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		if got := app.Containers[0].Volumes[0].Path; got != "/var/$$data/${project}" {
			t.Errorf("volume path = %q, want raw /var/$$data/${project}", got)
		}
		if got := app.Containers[1].Image; got != "registry.example.com/app:${environment}$$1" {
			t.Errorf("image = %q, want raw", got)
		}
	})

	t.Run("post-merge from inheritance cron-only non-transitive secrets and dropped proxy route", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: `project: acme
environment: main
name: shop
secrets:
  API_KEY: STORE_API_KEY
containers:
  web:
    image: nginx:1
    env:
      KEY: "${secrets.API_KEY}"
cron:
  nightly:
    from: web
    schedule: "0 3 * * *"
    command: ["run"]
`,
			"deploy.prod.yaml": "containers:\n  web:\n    env:\n      KEY: plain\n",
		})
		if _, err := deployfile.Read(dir, "prod"); err == nil || !strings.Contains(err.Error(), "secrets: API_KEY: not referenced") {
			t.Errorf("expected unused secrets refusal after from: inheritance drop, got %v", err)
		}

		cronOnlyDir := appFiles(t, map[string]string{
			deployfile.FileName: `project: acme
environment: main
name: nightly
secrets:
  A: B
  B: C
cron:
  job:
    image: alpine:3
    schedule: "0 3 * * *"
    env:
      ONE: "${secrets.A}"
      TWO: "${secrets.B}"
`,
		})
		spec, err := deployfile.Read(cronOnlyDir, "")
		if err != nil {
			t.Fatalf("Read cron-only: %v", err)
		}
		wantRefs := []deployfile.SecretRef{
			{Name: "A", StoreKey: "B"},
			{Name: "B", StoreKey: "C"},
		}
		if !slices.Equal(spec.Secrets, wantRefs) {
			t.Fatalf("Secrets = %+v, want %+v (non-transitive)", spec.Secrets, wantRefs)
		}
		app, err := spec.Resolve(deployfile.ResolveInput{Secrets: map[string]string{"B": "val-for-A", "C": "val-for-B"}})
		if err != nil {
			t.Fatalf("Resolve cron-only: %v", err)
		}
		if app.Cron[0].Env["ONE"].Value != "val-for-A" || app.Cron[0].Env["TWO"].Value != "val-for-B" {
			t.Errorf("cron env = %+v", app.Cron[0].Env)
		}

		droppedRouteDir := appFiles(t, map[string]string{
			deployfile.FileName: `project: acme
environment: main
name: shop
containers:
  web:
    image: nginx:1
    port: 80
    env:
      URL: "https://${proxy.site.host}"
proxy:
  site: {default_host: true, to: web}
`,
			"deploy.prod.yaml": "proxy:\n  site: null\n",
		})
		if _, err := deployfile.Read(droppedRouteDir, "prod"); err == nil || !strings.Contains(err.Error(), `unknown route "site"`) {
			t.Errorf("dropped proxy route = %v, want unknown route", err)
		}
	})

	t.Run("default_host wiring in command, pre_start entrypoint, healthcheck command, cron entrypoint, and cron env, and invalid domain", func(t *testing.T) {
		cases := map[string]string{
			"container command":    "containers:\n  web:\n    image: nginx:1\n    port: 80\n    command: ['--host', '${proxy.site.host}']\nproxy: {site: {default_host: true, to: web}}\n",
			"pre_start entrypoint": "containers:\n  web:\n    image: nginx:1\n    port: 80\n    pre_start:\n      entrypoint: ['bin/${proxy.site.host}']\nproxy: {site: {default_host: true, to: web}}\n",
			"healthcheck command":  "containers:\n  web:\n    image: nginx:1\n    port: 80\n    healthcheck:\n      command: ['curl', 'https://${proxy.site.host}/up']\nproxy: {site: {default_host: true, to: web}}\n",
			"cron entrypoint":      "containers:\n  web:\n    image: nginx:1\n    port: 80\ncron:\n  job:\n    image: alpine:3\n    schedule: '0 3 * * *'\n    entrypoint: ['bin/${proxy.site.host}']\nproxy: {site: {default_host: true, to: web}}\n",
			"mixed cron env":       "containers:\n  web:\n    image: nginx:1\n    port: 80\ncron:\n  job:\n    image: alpine:3\n    schedule: '0 3 * * *'\n    env:\n      HOOK: 'https://${proxy.site.host}/?t=${secrets.TOK}'\nproxy: {site: {default_host: true, to: web}}\n",
		}
		for name, body := range cases {
			t.Run(name, func(t *testing.T) {
				dir := appFiles(t, map[string]string{
					deployfile.FileName: "project: acme\nenvironment: main\nname: shop\n" + body,
				})
				spec, err := deployfile.Read(dir, "")
				if err != nil {
					t.Fatalf("Read: %v", err)
				}
				if _, err := spec.Resolve(deployfile.ResolveInput{}); err == nil || !strings.Contains(err.Error(), "needs a cluster domain") {
					t.Errorf("Resolve without domain = %v, want domain refusal", err)
				}
				if _, err := spec.Resolve(deployfile.ResolveInput{Domain: "BAD DOMAIN", Secrets: map[string]string{"TOK": "s"}}); err == nil {
					t.Errorf("Resolve with invalid domain succeeded")
				}
				if _, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com", Secrets: map[string]string{"TOK": "s"}}); err != nil {
					t.Errorf("Resolve with valid domain: %v", err)
				}
			})
		}
	})

	t.Run("offline healthcheck path starting with default_host quotes the template in the error", func(t *testing.T) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: `project: acme
environment: main
name: shop
containers:
  web:
    image: nginx:1
    port: 80
    healthcheck:
      path: "${proxy.site.host}"
proxy:
  site: {default_host: true, to: web}
`,
		})
		_, err := deployfile.Read(dir, "")
		if err == nil {
			t.Fatal("Read accepted healthcheck.path without leading slash")
		}
		if !strings.Contains(err.Error(), `"${proxy.site.host}" doesn't start with a slash`) {
			t.Errorf("error = %q, want operator template quoted without synthetic placeholder", err.Error())
		}
		if strings.Contains(err.Error(), "shop-site") {
			t.Errorf("error leaked synthetic placeholder: %q", err.Error())
		}
	})
}

func TestNilZeroFileMutationIsolationAndConcurrentResolve(t *testing.T) {
	var nilFile *deployfile.File
	if _, err := nilFile.AppForCheck(nil, nil); err == nil {
		t.Error("(*File)(nil).AppForCheck succeeded")
	}
	if _, err := nilFile.Resolve(deployfile.ResolveInput{}); err == nil {
		t.Error("(*File)(nil).Resolve succeeded")
	}
	var zeroFile deployfile.File
	if _, err := zeroFile.AppForCheck(nil, nil); err == nil {
		t.Error("zero File.AppForCheck succeeded")
	}
	if _, err := zeroFile.Resolve(deployfile.ResolveInput{}); err == nil {
		t.Error("zero File.Resolve succeeded")
	}

	dir := appFiles(t, map[string]string{
		"Dockerfile": "FROM scratch\n",
		deployfile.FileName: `project: acme
environment: main
name: shop
containers:
  web:
    build: .
    port: 80
    user: "33:33"
    volumes:
      data: /data
    env:
      KEY: "https://${proxy.site.host}/?k=${secrets.TOK}"
    pre_start:
      user: "33:33"
      command: ["migrate"]
    healthcheck:
      path: /up
      host: "${proxy.site.host}"
cron:
  nightly:
    from: web
    schedule: "0 3 * * *"
    command: ["run"]
proxy:
  site:
    default_host: true
    paths:
      /api: web
`,
	})
	spec, err := deployfile.Read(dir, "")
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	spec.CronFrom["nightly"] = "mutated-container"
	delete(spec.CronFrom, "nightly")

	first, err := spec.Resolve(deployfile.ResolveInput{
		Domain:          "c1.example.com",
		ContainerImages: map[string]string{"web": "reg/acme/main/shop/web@sha256:abc"},
		Secrets:         map[string]string{"TOK": "s1"},
	})
	if err != nil {
		t.Fatalf("first Resolve: %v", err)
	}
	if first.Cron[0].Image != "reg/acme/main/shop/web@sha256:abc" {
		t.Fatalf("cron image after CronFrom mutation = %q, want built web image", first.Cron[0].Image)
	}

	*first.Containers[0].User.Group = 999
	*first.Containers[0].PreStart.User.Group = 999
	first.Containers[0].Volumes[0].Path = "/mutated"
	first.Cron[0].Volumes[0].Path = "/mutated"
	first.Routes[0].Paths[0].Path = "/mutated"

	second, err := spec.Resolve(deployfile.ResolveInput{
		Domain:          "c1.example.com",
		ContainerImages: map[string]string{"web": "reg/acme/main/shop/web@sha256:abc"},
		Secrets:         map[string]string{"TOK": "s2"},
	})
	if err != nil {
		t.Fatalf("second Resolve: %v", err)
	}
	if *second.Containers[0].User.Group != 33 || *second.Containers[0].PreStart.User.Group != 33 {
		t.Errorf("User.Group mutated across Resolve calls")
	}
	if second.Containers[0].Volumes[0].Path != "/data" || second.Cron[0].Volumes[0].Path != "/data" {
		t.Errorf("Volumes mutated across Resolve calls")
	}
	if second.Routes[0].Paths[0].Path != "/api" {
		t.Errorf("Routes mutated across Resolve calls")
	}

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := spec.AppForCheck(map[string]string{"web": "reg/web:1"}, nil); err != nil {
				t.Errorf("concurrent AppForCheck %d: %v", i, err)
			}
			app, err := spec.Resolve(deployfile.ResolveInput{
				Domain:          "c1.example.com",
				ContainerImages: map[string]string{"web": "reg/web:1"},
				Secrets:         map[string]string{"TOK": "v"},
			})
			if err != nil {
				t.Errorf("concurrent Resolve %d: %v", i, err)
				return
			}
			if app.Containers[0].Env["KEY"].Value != "https://shop-site.c1.example.com/?k=v" {
				t.Errorf("concurrent Resolve %d env = %q", i, app.Containers[0].Env["KEY"].Value)
			}
		}(i)
	}
	wg.Wait()
}

func TestTemplateCompilationEscapingAndResolveProperties(t *testing.T) {
	cfg := &quick.Config{MaxCount: 200, Rand: rand.New(rand.NewSource(16))}
	prop := func(seed uint64) bool {
		rng := rand.New(rand.NewSource(int64(seed)))
		parts := []string{
			"plain",
			"$$",
			"$$9.99",
			"$${secrets.A}",
			"$${proxy.site.host}",
			"$2a$10$abc",
			"${project}",
			"${environment}",
			"${name}",
			"${proxy.site.host}",
			"${secrets.A}",
			"${secrets.B}",
		}
		n := 1 + rng.Intn(8)
		var raw strings.Builder
		var want strings.Builder
		secretA := "secA-${environment}-$$-$${secrets.B}"
		secretB := "secB-${proxy.site.host}-$$1"
		usedA, usedB := false, false
		for range n {
			p := parts[rng.Intn(len(parts))]
			raw.WriteString(p)
			switch p {
			case "$$":
				want.WriteString("$")
			case "$$9.99":
				want.WriteString("$9.99")
			case "$${secrets.A}":
				want.WriteString("${secrets.A}")
			case "$${proxy.site.host}":
				want.WriteString("${proxy.site.host}")
			case "${project}":
				want.WriteString("acme")
			case "${environment}":
				want.WriteString("main")
			case "${name}":
				want.WriteString("shop")
			case "${proxy.site.host}":
				want.WriteString("shop-site.c1.example.com")
			case "${secrets.A}":
				want.WriteString(secretA)
				usedA = true
			case "${secrets.B}":
				want.WriteString(secretB)
				usedB = true
			default:
				want.WriteString(p)
			}
		}
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n    env:\n      V: " + yamlQuote(raw.String()) + "\nproxy:\n  site: {default_host: true, to: web}\n",
		})
		spec, err := deployfile.Read(dir, "")
		if err != nil {
			t.Errorf("Read(%q): %v", raw.String(), err)
			return false
		}
		var wantRefs []deployfile.SecretRef
		if usedA {
			wantRefs = append(wantRefs, deployfile.SecretRef{Name: "A", StoreKey: "A"})
		}
		if usedB {
			wantRefs = append(wantRefs, deployfile.SecretRef{Name: "B", StoreKey: "B"})
		}
		if !slices.Equal(spec.Secrets, wantRefs) {
			t.Errorf("Secrets(%q) = %+v, want %+v", raw.String(), spec.Secrets, wantRefs)
			return false
		}
		pre, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com"})
		if err != nil {
			t.Errorf("pre-unlock Resolve(%q): %v", raw.String(), err)
			return false
		}
		if pre.Containers[0].Env["V"].Secret != (usedA || usedB) {
			t.Errorf("pre-unlock Secret flag mismatch for %q", raw.String())
			return false
		}
		if (usedA || usedB) && pre.Containers[0].Env["V"].Value != "" {
			t.Errorf("pre-unlock secret value non-empty for %q: %q", raw.String(), pre.Containers[0].Env["V"].Value)
			return false
		}
		post, err := spec.Resolve(deployfile.ResolveInput{
			Domain:  "c1.example.com",
			Secrets: map[string]string{"A": secretA, "B": secretB},
		})
		if err != nil {
			t.Errorf("post-unlock Resolve(%q): %v", raw.String(), err)
			return false
		}
		got := post.Containers[0].Env["V"]
		if got.Secret != (usedA || usedB) || got.Value != want.String() {
			t.Errorf("Resolve(%q) = %+v, want {Value:%q Secret:%t}", raw.String(), got, want.String(), usedA || usedB)
			return false
		}
		return true
	}
	if err := quick.Check(prop, cfg); err != nil {
		t.Fatal(err)
	}
}

func FuzzInterpolateAndResolve(f *testing.F) {
	for _, s := range []string{
		"${project}",
		"${environment}",
		"${name}",
		"${secrets.A}",
		"${proxy.site.host}",
		"https://${proxy.site.host}/?k=${secrets.A}",
		"$$9.99",
		"$${secrets.A}",
		"$$${environment}",
		"$2a$10$hash$",
		"${unclosed",
		"${}",
		"${ a }",
		"${databases.main.url}",
		"${proxy.missing.host}",
	} {
		f.Add(s, "val${secrets.B}$$1")
	}
	f.Fuzz(func(t *testing.T, expr, secretVal string) {
		dir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n    env:\n      V: " + yamlQuote(expr) + "\nproxy:\n  site: {default_host: true, to: web}\n",
		})
		spec, err := deployfile.Read(dir, "")
		if err != nil {
			if strings.ContainsAny(err.Error(), "\x1b\n\r") {
				t.Fatalf("Read error leaked control characters: %q", err.Error())
			}
			return
		}
		if _, err := spec.AppForCheck(nil, nil); err != nil {
			t.Fatalf("Read accepted file whose AppForCheck failed: %v", err)
		}
		secrets := map[string]string{}
		for _, ref := range spec.Secrets {
			secrets[ref.StoreKey] = secretVal
		}
		resolved, err := spec.Resolve(deployfile.ResolveInput{Domain: "c1.example.com", Secrets: secrets})
		if err != nil {
			t.Fatalf("Resolve failed after Read succeeded: %v", err)
		}
		v := resolved.Containers[0].Env["V"]
		if (len(spec.Secrets) > 0) != v.Secret {
			t.Fatalf("Secret flag=%t disagrees with spec.Secrets=%+v", v.Secret, spec.Secrets)
		}
		if len(spec.Secrets) > 0 && secretVal != "" && !strings.Contains(v.Value, secretVal) {
			t.Fatalf("resolved secret env %q does not contain literal secret %q", v.Value, secretVal)
		}
		cmdDir := appFiles(t, map[string]string{
			deployfile.FileName: "project: acme\nenvironment: main\nname: shop\ncontainers:\n  web:\n    image: nginx:1\n    port: 80\n    command: [\"run\", " + yamlQuote(expr) + "]\nproxy:\n  site: {default_host: true, to: web}\n",
		})
		cmdSpec, cmdErr := deployfile.Read(cmdDir, "")
		if cmdErr == nil && len(cmdSpec.Secrets) > 0 {
			t.Fatalf("Read accepted secret in command: %+v", cmdSpec.Secrets)
		}
	})
}

func yamlQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < 0x20 || c == 0x7f {
				b.WriteString(`\x`)
				const hex = "0123456789abcdef"
				b.WriteByte(hex[c>>4])
				b.WriteByte(hex[c&0xf])
			} else {
				b.WriteByte(c)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}
