//! The protocol's own error codes stay outside the ranges ACP reserves.
//!
//! The constants are read from the source of `error_code`, so one added later
//! is held to the rule without being listed here.

use std::ops::RangeInclusive;

const SOURCE: &str = include_str!("../src/envelope.rs");

const JSON_RPC_AND_ACP: [&str; 10] = [
    "PARSE_ERROR",
    "INVALID_REQUEST",
    "METHOD_NOT_FOUND",
    "INVALID_PARAMS",
    "INTERNAL_ERROR",
    "REQUEST_CANCELLED",
    "AUTH_REQUIRED",
    "RESOURCE_NOT_FOUND",
    "OVERLOADED",
    "UNSUPPORTED_ACP_VERSION",
];

const RESERVED: [RangeInclusive<i64>; 2] = [-32768..=-32000, -32899..=-32800];

fn is_reserved(code: i64) -> bool {
    RESERVED.iter().any(|range| range.contains(&code))
}

fn error_code_constants() -> Vec<(&'static str, i64)> {
    let module = SOURCE
        .split_once("pub mod error_code {")
        .unwrap_or_else(|| panic!("envelope.rs holds the error_code module"))
        .1;
    let module = module
        .split_once("\n}\n")
        .unwrap_or_else(|| panic!("the error_code module closes"))
        .0;
    module
        .lines()
        .filter_map(|line| line.trim().strip_prefix("pub const "))
        .map(|constant| {
            let (name, value) = constant
                .split_once(": i64 = ")
                .unwrap_or_else(|| panic!("`{constant}` is not an i64 constant"));
            let code = value
                .trim_end_matches(';')
                .parse()
                .unwrap_or_else(|_| panic!("`{name}` is not a number literal"));
            (name, code)
        })
        .collect()
}

#[test]
fn a_code_of_the_protocols_own_lies_outside_the_reserved_ranges() {
    let own: Vec<_> = error_code_constants()
        .into_iter()
        .filter(|(name, _)| !JSON_RPC_AND_ACP.contains(name))
        .collect();
    assert!(own.len() >= 8, "the protocol's own codes were not found");
    let inside: Vec<_> = own.iter().filter(|(_, code)| is_reserved(*code)).collect();
    assert!(
        inside.is_empty(),
        "codes inside ACP's reserved ranges (-32768..=-32000, -32899..=-32800): {inside:?}"
    );
}

#[test]
fn json_rpc_and_acp_codes_are_all_in_the_reserved_ranges() {
    let constants = error_code_constants();
    for name in JSON_RPC_AND_ACP {
        let (_, code) = constants
            .iter()
            .find(|(constant, _)| *constant == name)
            .unwrap_or_else(|| panic!("{name} is listed as ACP's and is not a constant"));
        assert!(
            is_reserved(*code),
            "{name} ({code}) is not ACP's or JSON-RPC's"
        );
    }
}
