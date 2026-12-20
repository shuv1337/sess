//! #38: `sess-recall --help`/`--version` exit 0 with the stdin JSON contract,
//! and `invalid_request` failures carry actionable, non-reflective messages.
use assert_cmd::Command;
use serde_json::Value;

const SECRET: &str = "sk-live-SECRETVALUE0123456789";

fn run(args: &[&str], stdin: &str) -> std::process::Output {
    let tmp = tempfile::tempdir().unwrap();
    Command::cargo_bin("sess-recall")
        .unwrap()
        .args(args)
        .env("SESS_RECALL_CONFIG", tmp.path().join("absent.toml"))
        .write_stdin(stdin)
        .output()
        .unwrap()
}

/// Asserts the frozen failure envelope and returns its message.
fn invalid_message(out: &std::process::Output) -> String {
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stderr.is_empty(), "structured failures write no stderr");
    let text = String::from_utf8(out.stdout.clone()).unwrap();
    assert_eq!(text.lines().count(), 1, "one-line JSON envelope: {text}");
    let body: Value = serde_json::from_str(&text).unwrap();
    let obj = body.as_object().unwrap();
    assert_eq!(obj.len(), 1);
    let error = body["error"].as_object().unwrap();
    assert_eq!(error.len(), 2);
    assert_eq!(body["error"]["code"], "invalid_request");
    let message = body["error"]["message"].as_str().unwrap().to_string();
    assert_ne!(
        message, "Invalid recall request",
        "message must be specific"
    );
    assert!(message.len() <= 480 && !message.contains('\n'));
    assert!(!text.contains(SECRET) && !text.contains("SECRETVALUE"));
    assert!(!text.contains("/home/") && !text.contains("/tmp/"));
    message
}

#[test]
fn help_and_version_exit_zero_and_document_stdin_contract() {
    for args in [&["--help"][..], &["-h"], &["help"]] {
        let out = run(args, "");
        assert!(out.status.success(), "{args:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        for needle in [
            "search",
            "view",
            "verify",
            "--json",
            "stdin",
            "positional",
            "camelCase",
            "invalid_request",
        ] {
            assert!(
                text.contains(needle),
                "{args:?} help lacks {needle}: {text}"
            );
        }
        assert!(!text.trim_start().starts_with('{'));
    }
    for args in [&["--version"][..], &["-V"], &["search", "--version"]] {
        let out = run(args, "");
        assert!(out.status.success(), "{args:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(text.contains(env!("CARGO_PKG_VERSION")), "{text}");
    }
}

#[test]
fn subcommand_help_lists_request_fields() {
    let cases: [(&str, &[&str]); 3] = [
        (
            "search",
            &[
                "query",
                "scope",
                "projectPath",
                "host",
                "agent",
                "since",
                "until",
                "limit",
                "offset",
                "mode",
                "noGroup",
            ],
        ),
        (
            "view",
            &[
                "corpus",
                "conversationId",
                "scope",
                "projectPath",
                "offset",
                "limit",
                "maxChars",
            ],
        ),
        ("verify", &["host", "logicalPath", "sha256"]),
    ];
    for (command, fields) in cases {
        for flag in ["--help", "-h"] {
            let out = run(&[command, flag], "");
            assert!(out.status.success(), "{command} {flag}");
            let text = String::from_utf8(out.stdout).unwrap();
            assert!(text.contains("--json") && text.contains("stdin"));
            for field in fields {
                assert!(text.contains(field), "{command} help lacks {field}");
            }
        }
    }
}

#[test]
fn serve_stdin_never_prints_help() {
    for args in [
        &["--serve-stdin", "--help"][..],
        &["--serve-stdin", "-V"],
        &["--serve-stdin", "search", "--help"],
    ] {
        let out = run(args, "");
        assert_eq!(out.status.code(), Some(1), "{args:?}");
        let body: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(body["error"]["code"], "invalid_request");
    }
}

#[test]
fn bad_cli_arguments_name_the_flag_without_echoing_values() {
    let positional = invalid_message(&run(&["search", "--json", SECRET], ""));
    assert!(positional.contains("positional") && positional.contains("stdin"));

    let unknown = invalid_message(&run(&["search", "--json", "--foo"], ""));
    assert!(unknown.contains("`--foo`"), "{unknown}");

    let with_value = invalid_message(&run(
        &["view", "--json", &format!("--api-key={SECRET}")],
        "",
    ));
    assert!(with_value.contains("`--api-key`"), "{with_value}");

    let missing = invalid_message(&run(&["search"], ""));
    assert!(missing.contains("`--json`"), "{missing}");

    let subcommand = invalid_message(&run(&[SECRET], ""));
    assert!(subcommand.contains("subcommand"), "{subcommand}");

    let none = invalid_message(&run(&[], ""));
    assert!(none.contains("subcommand"), "{none}");
}

#[test]
fn bad_stdin_json_reports_field_level_errors_without_echoing_secrets() {
    let s = SECRET;
    let cases: Vec<(&str, String, &str)> = vec![
        ("search", String::new(), "empty"),
        ("search", format!(r#"{{"query":"{s}""#), "not valid JSON"),
        ("search", "[1,2]".into(), "JSON object"),
        (
            "search",
            format!(r#"{{"query":"x","scope":"all","{s}":1}}"#),
            "unknown field",
        ),
        (
            "search",
            format!(r#"{{"query":"x","project_path":"/tmp/{s}"}}"#),
            "`projectPath`",
        ),
        ("search", r#"{"scope":"all"}"#.into(), "`query`"),
        (
            "search",
            format!(r#"{{"query":"x","scope":"all","limit":"{s}"}}"#),
            "`limit`",
        ),
        (
            "search",
            r#"{"query":"x","scope":"all","limit":21}"#.into(),
            "`limit`",
        ),
        (
            "search",
            format!(r#"{{"query":"x","scope":"{s}"}}"#),
            "`scope`",
        ),
        ("search", format!(r#"{{"query":"{s}"}}"#), "`projectPath`"),
        (
            "search",
            format!(r#"{{"query":"x","projectPath":"rel/{s}"}}"#),
            "`projectPath`",
        ),
        (
            "search",
            format!(r#"{{"query":"x","scope":"all","mode":"{s}"}}"#),
            "`mode`",
        ),
        (
            "search",
            format!(r#"{{"query":"x","scope":"all","agent":"{s}"}}"#),
            "`agent`",
        ),
        (
            "search",
            format!(r#"{{"query":"x","scope":"all","since":"{s}"}}"#),
            "`since`",
        ),
        (
            "search",
            format!(r#"{{"query":"{}","scope":"all"}}"#, s.repeat(40)),
            "`query`",
        ),
        (
            "view",
            format!(r#"{{"corpus":"{s}","conversationId":"local:1","scope":"all"}}"#),
            "`corpus`",
        ),
        (
            "view",
            format!(r#"{{"corpus":"local","conversationId":"/tmp/{s}","scope":"all"}}"#),
            "`conversationId`",
        ),
        (
            "view",
            r#"{"corpus":"local","scope":"all"}"#.into(),
            "`conversationId`",
        ),
        (
            "view",
            r#"{"corpus":"local","conversationId":"local:1","scope":"all","maxChars":0}"#.into(),
            "`maxChars`",
        ),
        (
            "verify",
            format!(r#"{{"host":"h","logicalPath":"home/a","sha256":"{s}"}}"#),
            "`sha256`",
        ),
        (
            "verify",
            format!(
                r#"{{"host":"{s}","logicalPath":"home/a","sha256":"{}"}}"#,
                "a".repeat(64)
            ),
            "`host`",
        ),
        (
            "verify",
            format!(
                r#"{{"host":"h","logicalPath":"/tmp/{s}","sha256":"{}"}}"#,
                "a".repeat(64)
            ),
            "`logicalPath`",
        ),
    ];
    for (command, body, expect) in cases {
        let message = invalid_message(&run(&[command, "--json"], &body));
        assert!(
            message.contains(expect),
            "{command} {body}: expected {expect:?} in {message:?}"
        );
    }
}
