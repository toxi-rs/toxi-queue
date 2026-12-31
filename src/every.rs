//! `@every 30s`, the fixed-interval form a cron schedule can take.

pub(crate) fn is_every(expr: &str) -> bool {
    expr.trim_start().starts_with("@every")
}

/// The interval in seconds. `s`, `m`, `h` and `d` units, one number.
pub(crate) fn parse(expr: &str) -> Result<u64, String> {
    let rest = expr.trim().trim_start_matches("@every").trim();
    let split = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
    let (number, unit) = rest.split_at(split);
    let n: u64 = number
        .parse()
        .map_err(|_| "expected @every followed by a number and s, m, h or d".to_string())?;
    let scale = match unit.trim() {
        "" | "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        other => return Err(format!("unknown unit {other:?}, expected s, m, h or d")),
    };
    match n.checked_mul(scale) {
        Some(0) => Err("the interval must be at least one second".to_string()),
        Some(secs) => Ok(secs),
        None => Err("the interval is too long".to_string()),
    }
}
