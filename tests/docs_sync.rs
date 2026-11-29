//! Ensures CLAUDE.md and AGENTS.md stay synchronized.

use std::fs;

const MARKER: &str = "<!-- BEGIN SHARED CONVENTIONS -->";

#[test]
fn claude_and_agents_shared_conventions_match_verbatim() {
    let claude = fs::read_to_string("CLAUDE.md").expect("read CLAUDE.md");
    let agents = fs::read_to_string("AGENTS.md").expect("read AGENTS.md");

    let claude_shared = claude
        .split_once(MARKER)
        .expect("CLAUDE.md must contain shared marker")
        .1;
    let agents_shared = agents
        .split_once(MARKER)
        .expect("AGENTS.md must contain shared marker")
        .1;

    assert_eq!(
        claude_shared, agents_shared,
        "CLAUDE.md and AGENTS.md drifted below `{MARKER}`"
    );
}
