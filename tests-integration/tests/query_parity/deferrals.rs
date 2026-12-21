//! Temporary exceptions keyed by MANIFEST operation and surface. The live
//! check also builds standalone so only that CI step needs GitHub access.

use std::collections::HashSet;
use std::process::Command;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum Surface {
    Cli,
    Mcp,
    Ui,
}

type Deferral = (&'static str, Surface, u64);

pub const DEFERRED: &[Deferral] = &[];

pub fn validate(rows: &[Deferral], operations: &[&str]) -> Result<(), String> {
    let mut seen = HashSet::new();
    for &(op, surface, issue) in rows {
        if issue == 0 {
            return Err(format!("{op} {surface:?} needs a positive issue number"));
        }
        if !operations.contains(&op) {
            return Err(format!("{op} {surface:?} #{issue} has no MANIFEST row"));
        }
        if !seen.insert((op, surface)) {
            return Err(format!("duplicate deferral for {op} {surface:?}"));
        }
    }
    Ok(())
}

pub fn check_surface(
    rows: &[Deferral],
    operation: &str,
    surface: Surface,
    present: bool,
) -> Result<(), String> {
    let deferred = rows
        .iter()
        .find(|&&(op, s, _)| op == operation && s == surface);
    match (present, deferred) {
        (false, None) => Err(format!("{operation} missing {surface:?}")),
        (true, Some((_, _, issue))) => Err(format!(
            "{operation} already has {surface:?}, remove deferral #{issue}"
        )),
        _ => Ok(()),
    }
}

fn check_issues(rows: &[Deferral], lookup: impl Fn(u64) -> Result<String, String>) -> Vec<String> {
    let mut errors = Vec::new();
    for &(op, surface, issue) in rows {
        let row = format!("{op} {surface:?} #{issue}");
        match lookup(issue) {
            Ok(state) if state == "open" => {}
            Ok(state) => errors.push(format!("{row}: {state}")),
            Err(error) => errors.push(format!("{row}: lookup failed: {error}")),
        }
    }
    errors
}

fn github_state(issue: u64) -> Result<String, String> {
    let output = Command::new("gh")
        .args([
            "api",
            &format!("repos/cedricziel/signaldb/issues/{issue}"),
            "--jq",
            "if .pull_request then \"pull request\" else .state end",
        ])
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).trim().to_owned());
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

#[test]
#[ignore = "requires GitHub access via gh, run explicitly by Check & Lint"]
fn deferred_issues_are_open() {
    println!("{} deferred surfaces", DEFERRED.len());
    for (op, surface, issue) in DEFERRED {
        println!("{op} {surface:?} #{issue}");
    }
    let errors = check_issues(DEFERRED, github_state);
    assert!(errors.is_empty(), "{}", errors.join("\n"));
}

#[test]
fn rejects_untracked_duplicate_and_orphan_deferrals() {
    let rows = [("query_sources", Surface::Ui, 769)];
    let operations = ["query_sources"];
    assert!(validate(&rows, &operations).is_ok());
    assert!(validate(&[("query_sources", Surface::Cli, 0)], &operations).is_err());
    assert!(validate(&[rows[0], rows[0]], &operations).is_err());
    assert!(validate(&rows, &[]).is_err());
}

#[test]
fn only_open_issues_allow_a_deferral() {
    let rows = [
        ("query_sources", Surface::Ui, 769),
        ("query_ir", Surface::Mcp, 42),
    ];
    let errors = check_issues(&rows, |issue| {
        Ok(if issue == 769 { "closed" } else { "open" }.to_owned())
    });
    assert_eq!(errors, ["query_sources Ui #769: closed"]);
    assert_eq!(check_issues(&rows, |_| Err("offline".into())).len(), 2);
    assert_eq!(check_issues(&rows, |_| Ok("unknown".into())).len(), 2);
}

#[test]
fn a_deferral_only_excuses_its_missing_surface() {
    let rows = [("query_sources", Surface::Cli, 769)];
    assert!(check_surface(&rows, "query_sources", Surface::Cli, false).is_ok());
    assert!(check_surface(&rows, "query_sources", Surface::Cli, true).is_err());
    assert!(check_surface(&rows, "query_sources", Surface::Mcp, false).is_err());
    assert!(check_surface(&rows, "query_ir", Surface::Cli, false).is_err());
    assert!(check_surface(&rows, "query_ir", Surface::Cli, true).is_ok());
}
