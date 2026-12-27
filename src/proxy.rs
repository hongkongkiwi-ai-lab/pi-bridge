//! Unified outbound proxy resolution, credential redaction, and child process env propagation.

const PROXY_ENV_PRIORITY: &[&str] = &[
    "MCP_PROXY",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "ALL_PROXY",
    "SOCKS_PROXY",
];

const NO_PROXY_ENV: &str = "NO_PROXY";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProxyConfig {
    pub proxy: Option<String>,
    pub no_proxy: Option<String>,
    pub from_cli_proxy: bool,
    pub from_cli_no_proxy: bool,
}

impl ProxyConfig {
    /// Resolve proxy configuration from CLI flags and the current process environment,
    /// emitting any override warnings to `stderr` (never `stdout`).
    pub fn resolve(cli_proxy: Option<&str>, cli_no_proxy: Option<&str>) -> Self {
        let env_vars: Vec<(String, String)> = std::env::vars().collect();
        let (config, warnings) = resolve_from_env(cli_proxy, cli_no_proxy, &env_vars);
        for warning in warnings {
            eprintln!("{warning}");
        }
        config
    }

    /// Propagate resolved proxy environment variables onto a `tokio::process::Command`.
    pub fn apply_to_command(&self, cmd: &mut tokio::process::Command) {
        self.apply_to_std_command(cmd.as_std_mut());
    }

    /// Propagate resolved proxy environment variables onto a `std::process::Command`.
    pub fn apply_to_std_command(&self, cmd: &mut std::process::Command) {
        if let Some(proxy) = &self.proxy {
            for key in [
                "HTTP_PROXY",
                "HTTPS_PROXY",
                "ALL_PROXY",
                "http_proxy",
                "https_proxy",
                "all_proxy",
            ] {
                cmd.env(key, proxy);
            }

            if is_socks_url(proxy) {
                cmd.env("SOCKS_PROXY", proxy);
                cmd.env("socks_proxy", proxy);
            } else if self.from_cli_proxy {
                cmd.env_remove("SOCKS_PROXY");
                cmd.env_remove("socks_proxy");
            }

            if self.from_cli_proxy {
                cmd.env_remove("MCP_PROXY");
                cmd.env_remove("mcp_proxy");
            }
        }

        if let Some(no_proxy) = &self.no_proxy {
            cmd.env("NO_PROXY", no_proxy);
            cmd.env("no_proxy", no_proxy);
        }
    }
}

fn is_socks_url(url: &str) -> bool {
    url.to_ascii_lowercase().starts_with("socks")
}

/// Redact credentials (`user:pass@` or `user@`) from a proxy URL for safe logging.
pub fn redact_proxy_url(url: &str) -> String {
    let trimmed = url.trim();
    let (prefix, rest) = match trimmed.find("://") {
        Some(idx) => (&trimmed[..idx + 3], &trimmed[idx + 3..]),
        None => ("", trimmed),
    };

    // Only inspect the authority segment (before any path, query, or fragment).
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let suffix = &rest[authority_end..];

    // Use rfind so passwords containing '@' are still fully redacted.
    match authority.rfind('@') {
        Some(at_idx) => format!("{prefix}***@{}{suffix}", &authority[at_idx + 1..]),
        None => trimmed.to_string(),
    }
}

fn normalize_opt(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
}

/// Pure, deterministic proxy resolution helper for testing and runtime use.
pub fn resolve_from_env(
    cli_proxy: Option<&str>,
    cli_no_proxy: Option<&str>,
    env_vars: &[(String, String)],
) -> (ProxyConfig, Vec<String>) {
    let mut warnings = Vec::new();

    let cli_proxy = normalize_opt(cli_proxy);
    let cli_no_proxy = normalize_opt(cli_no_proxy);

    // Collect all non-empty proxy env vars matching supported names (case-insensitive).
    let mut env_proxies: Vec<(&str, &str)> = Vec::new();
    let mut best_env_proxy: Option<String> = None;

    for canonical in PROXY_ENV_PRIORITY {
        for (k, v) in env_vars {
            if k.eq_ignore_ascii_case(canonical) {
                let v_trimmed = v.trim();
                if !v_trimmed.is_empty() {
                    env_proxies.push((k.as_str(), v_trimmed));
                    if best_env_proxy.is_none() {
                        best_env_proxy = Some(v_trimmed.to_string());
                    }
                }
            }
        }
    }

    let (proxy, from_cli_proxy) = match cli_proxy {
        Some(cli_val) => {
            if !env_proxies.is_empty() {
                let overridden = env_proxies
                    .iter()
                    .map(|(k, v)| format!("{k}={}", redact_proxy_url(v)))
                    .collect::<Vec<_>>()
                    .join(", ");
                warnings.push(format!(
                    "warning: --proxy ({}) overrides proxy environment variable(s): {overridden}",
                    redact_proxy_url(&cli_val)
                ));
            }
            (Some(cli_val), true)
        }
        None => (best_env_proxy, false),
    };

    // Collect all non-empty NO_PROXY env vars (case-insensitive).
    let mut env_no_proxies: Vec<(&str, &str)> = Vec::new();
    for (k, v) in env_vars {
        if k.eq_ignore_ascii_case(NO_PROXY_ENV) {
            let v_trimmed = v.trim();
            if !v_trimmed.is_empty() {
                env_no_proxies.push((k.as_str(), v_trimmed));
            }
        }
    }

    let (no_proxy, from_cli_no_proxy) = match cli_no_proxy {
        Some(cli_val) => {
            if !env_no_proxies.is_empty() {
                let overridden = env_no_proxies
                    .iter()
                    .map(|(k, _)| *k)
                    .collect::<Vec<_>>()
                    .join(", ");
                warnings.push(format!(
                    "warning: --no-proxy ({cli_val}) overrides environment variable(s): {overridden}"
                ));
            }
            (Some(cli_val), true)
        }
        None => (env_no_proxies.first().map(|(_, v)| (*v).to_string()), false),
    };

    (
        ProxyConfig {
            proxy,
            no_proxy,
            from_cli_proxy,
            from_cli_no_proxy,
        },
        warnings,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsStr;

    fn get_cmd_env<'a>(cmd: &'a std::process::Command, key: &str) -> Option<Option<&'a OsStr>> {
        cmd.get_envs()
            .find(|(k, _)| *k == OsStr::new(key))
            .map(|(_, v)| v)
    }

    fn env_pairs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn redacts_credentials_in_proxy_urls() {
        assert_eq!(
            redact_proxy_url("http://alice:s3cr3t@proxy.corp:8080"),
            "http://***@proxy.corp:8080"
        );
        assert_eq!(
            redact_proxy_url("socks5://user:p@ssword@127.0.0.1:1080"),
            "socks5://***@127.0.0.1:1080"
        );
        assert_eq!(
            redact_proxy_url("https://token@proxy.example.com:3128/path?a=b"),
            "https://***@proxy.example.com:3128/path?a=b"
        );
        assert_eq!(
            redact_proxy_url("http://proxy.local:8080"),
            "http://proxy.local:8080"
        );
        assert_eq!(
            redact_proxy_url("http://proxy.local:8080/user@path"),
            "http://proxy.local:8080/user@path"
        );
        assert_eq!(
            redact_proxy_url("alice:secret@proxy.local:8080"),
            "***@proxy.local:8080"
        );
    }

    #[test]
    fn cli_proxy_overrides_env_and_warns_with_redacted_credentials() {
        let env = env_pairs(&[
            ("HTTP_PROXY", "http://envuser:envpass@old-proxy:8080"),
            ("socks_proxy", "socks5://socksuser:sockspass@127.0.0.1:1080"),
        ]);

        let (cfg, warnings) =
            resolve_from_env(Some("http://cliuser:clipass@new-proxy:3128"), None, &env);

        assert_eq!(
            cfg.proxy.as_deref(),
            Some("http://cliuser:clipass@new-proxy:3128")
        );
        assert!(cfg.from_cli_proxy);
        assert_eq!(warnings.len(), 1);
        let w = &warnings[0];
        assert!(w.contains("http://***@new-proxy:3128"), "warning: {w}");
        assert!(
            w.contains("HTTP_PROXY=http://***@old-proxy:8080"),
            "warning: {w}"
        );
        assert!(
            w.contains("socks_proxy=socks5://***@127.0.0.1:1080"),
            "warning: {w}"
        );
        // Ensure no raw credentials leak into warnings.
        for secret in [
            "cliuser",
            "clipass",
            "envuser",
            "envpass",
            "socksuser",
            "sockspass",
        ] {
            assert!(
                !w.contains(secret),
                "secret {secret} leaked in warning: {w}"
            );
        }
    }

    #[test]
    fn cli_no_proxy_overrides_env_and_warns() {
        let env = env_pairs(&[("no_proxy", "localhost,127.0.0.1")]);

        let (cfg, warnings) = resolve_from_env(None, Some("localhost,.internal"), &env);

        assert_eq!(cfg.no_proxy.as_deref(), Some("localhost,.internal"));
        assert!(cfg.from_cli_no_proxy);
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("--no-proxy (localhost,.internal)"));
        assert!(warnings[0].contains("no_proxy"));
    }

    #[test]
    fn no_warning_when_only_one_source_or_neither_set() {
        let empty: Vec<(String, String)> = Vec::new();

        let (cfg_none, w_none) = resolve_from_env(None, None, &empty);
        assert_eq!(cfg_none, ProxyConfig::default());
        assert!(w_none.is_empty());

        let (cfg_cli, w_cli) =
            resolve_from_env(Some("http://proxy:8080"), Some("localhost"), &empty);
        assert_eq!(cfg_cli.proxy.as_deref(), Some("http://proxy:8080"));
        assert_eq!(cfg_cli.no_proxy.as_deref(), Some("localhost"));
        assert!(w_cli.is_empty());

        let env = env_pairs(&[
            ("HTTPS_PROXY", "http://env-proxy:8080"),
            ("NO_PROXY", "127.0.0.1"),
        ]);
        let (cfg_env, w_env) = resolve_from_env(None, None, &env);
        assert_eq!(cfg_env.proxy.as_deref(), Some("http://env-proxy:8080"));
        assert_eq!(cfg_env.no_proxy.as_deref(), Some("127.0.0.1"));
        assert!(!cfg_env.from_cli_proxy);
        assert!(!cfg_env.from_cli_no_proxy);
        assert!(w_env.is_empty());
    }

    #[test]
    fn resolves_socks_proxy_and_case_insensitive_env_vars() {
        let env_socks = env_pairs(&[
            ("socks_proxy", "socks5://127.0.0.1:1080"),
            ("No_Proxy", "localhost,.corp"),
        ]);
        let (cfg, warnings) = resolve_from_env(None, None, &env_socks);
        assert_eq!(cfg.proxy.as_deref(), Some("socks5://127.0.0.1:1080"));
        assert_eq!(cfg.no_proxy.as_deref(), Some("localhost,.corp"));
        assert!(warnings.is_empty());

        // MCP_PROXY takes precedence over HTTPS_PROXY, HTTP_PROXY, ALL_PROXY, SOCKS_PROXY
        let env_priority = env_pairs(&[
            ("SOCKS_PROXY", "socks5://socks:1080"),
            ("all_proxy", "http://all:8080"),
            ("Http_Proxy", "http://http:8080"),
            ("https_proxy", "http://https:8080"),
            ("mcp_proxy", "http://mcp:8080"),
        ]);
        let (cfg_prio, _) = resolve_from_env(None, None, &env_priority);
        assert_eq!(cfg_prio.proxy.as_deref(), Some("http://mcp:8080"));
    }

    #[test]
    fn propagates_proxy_env_to_child_command() {
        let cfg = ProxyConfig {
            proxy: Some("http://proxy.internal:8080".to_string()),
            no_proxy: Some("localhost,127.0.0.1".to_string()),
            from_cli_proxy: true,
            from_cli_no_proxy: true,
        };

        let mut cmd = tokio::process::Command::new("echo");
        cfg.apply_to_command(&mut cmd);

        let std_cmd = cmd.as_std();
        for key in [
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "http_proxy",
            "https_proxy",
            "all_proxy",
        ] {
            assert_eq!(
                get_cmd_env(std_cmd, key),
                Some(Some(OsStr::new("http://proxy.internal:8080"))),
                "missing or wrong {key}"
            );
        }
        assert_eq!(
            get_cmd_env(std_cmd, "NO_PROXY"),
            Some(Some(OsStr::new("localhost,127.0.0.1")))
        );
        assert_eq!(
            get_cmd_env(std_cmd, "no_proxy"),
            Some(Some(OsStr::new("localhost,127.0.0.1")))
        );
        // Stale SOCKS_PROXY / MCP_PROXY should be removed when CLI --proxy is non-socks
        assert_eq!(get_cmd_env(std_cmd, "SOCKS_PROXY"), Some(None));
        assert_eq!(get_cmd_env(std_cmd, "MCP_PROXY"), Some(None));
    }

    #[test]
    fn propagates_socks_proxy_env_to_child_command() {
        let cfg = ProxyConfig {
            proxy: Some("socks5://127.0.0.1:1080".to_string()),
            no_proxy: None,
            from_cli_proxy: false,
            from_cli_no_proxy: false,
        };

        let mut cmd = tokio::process::Command::new("echo");
        cfg.apply_to_command(&mut cmd);

        let std_cmd = cmd.as_std();
        assert_eq!(
            get_cmd_env(std_cmd, "ALL_PROXY"),
            Some(Some(OsStr::new("socks5://127.0.0.1:1080")))
        );
        assert_eq!(
            get_cmd_env(std_cmd, "SOCKS_PROXY"),
            Some(Some(OsStr::new("socks5://127.0.0.1:1080")))
        );
        assert_eq!(
            get_cmd_env(std_cmd, "HTTP_PROXY"),
            Some(Some(OsStr::new("socks5://127.0.0.1:1080")))
        );
    }
}
