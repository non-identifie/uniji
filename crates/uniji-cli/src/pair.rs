//! The link a device pairs from, the devices paired, and replacing a
//! translator's token.

use std::io::Write;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use qrcode::QrCode;
use qrcode::render::unicode::Dense1x2;
use uniji_server::devices::{CODE_LIFETIME, DeviceStore};
use uniji_server::listener_token::ListenerToken;

use crate::document;
use crate::terminal::neutralize;

#[derive(clap::Subcommand)]
pub(crate) enum DeviceAction {
    /// Print each paired device's id, name, when it paired and when it was last seen.
    List(crate::JsonArg),
    /// Refuse a device's next handshake and close its open connections.
    Revoke {
        /// The device's id, or its name when no other device shares it.
        device: String,
    },
}

/// Runs `uniji device`'s verb against the devices kept in `store`.
pub(crate) fn run_device(action: DeviceAction, store: &Path) -> Result<()> {
    let out = &mut std::io::stdout().lock();
    match action {
        DeviceAction::List(output) => list_devices(store, output.json, out),
        DeviceAction::Revoke { device } => revoke_device(store, &device, out),
    }
}

/// RFC 3986's unreserved characters stay bare; everything else is escaped.
const ESCAPED: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// What a pairing link carries for the device to present.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Secret<'a> {
    /// The daemon's one-time pairing code.
    Code(&'a str),
    /// A translator's listener token.
    Token(&'a str),
}

impl std::fmt::Debug for Secret<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (kind, secret) = match self {
            Self::Code(code) => ("Code", code),
            Self::Token(token) => ("Token", token),
        };
        write!(f, "{kind}({} bytes)", secret.len())
    }
}

/// The `uniji://server/add` link a device pairs from.
pub fn pairing_link(address: &str, secret: Secret<'_>, name: Option<&str>) -> String {
    let escape = |value: &str| utf8_percent_encode(value, ESCAPED).to_string();
    let (key, value) = match secret {
        Secret::Code(code) => ("code", code),
        Secret::Token(token) => ("token", token),
    };
    let mut link = format!(
        "uniji://server/add?kind=uniji&address={}&{key}={}",
        escape(address),
        escape(value)
    );
    if let Some(name) = name {
        link.push_str("&name=");
        link.push_str(&escape(name));
    }
    link
}

/// A translator's link. Mints the token when the server has not started yet,
/// so pairing may come first.
///
/// # Errors
///
/// When `address` is not one a device can reach, the token cannot be read or minted, or
/// `out` cannot be written.
pub fn print(token: &Path, address: &str, name: Option<&str>, out: &mut impl Write) -> Result<()> {
    check_address(address)?;
    let token = ListenerToken::ensure(token)?.read()?;
    emit(&pairing_link(address, Secret::Token(&token), name), out)?;
    warn_if_cleartext(address, out)
}

/// The daemon's link, carrying a code minted into `store`, on `out`. What the pairing grants
/// and the cleartext warning go to `err`.
///
/// # Errors
///
/// When `address` is not one a device can reach, no code can be minted, or `out` or `err`
/// cannot be written.
pub fn print_code(
    store: &Path,
    address: &str,
    name: Option<&str>,
    json: bool,
    out: &mut impl Write,
    err: &mut impl Write,
) -> Result<()> {
    check_address(address)?;
    let code = DeviceStore::open(store)?.mint_code()?;
    let link = pairing_link(address, Secret::Code(&code), name);
    if json {
        document::emit(
            &document::Pairing {
                link,
                valid_for_secs: CODE_LIFETIME.as_secs(),
            },
            out,
        )?;
    } else {
        emit(&link, out)?;
        writeln!(
            out,
            "good once, for {} minutes",
            CODE_LIFETIME.as_secs() / 60
        )?;
    }
    writeln!(
        err,
        "this device will be able to run agents and read files as you until \
         `uniji device revoke` takes it back"
    )?;
    warn_if_cleartext(address, err)
}

/// `uniji device list`, as text or as one JSON document.
///
/// # Errors
///
/// When the device store cannot be read or `out` cannot be written.
pub fn list_devices(store: &Path, json: bool, out: &mut impl Write) -> Result<()> {
    let devices = DeviceStore::open(store)?.list()?;
    if json {
        return document::emit(
            &document::DeviceList {
                devices: devices
                    .into_iter()
                    .map(|device| document::Device {
                        id: device.id.to_string(),
                        name: device.name,
                        paired_at: device.paired_at,
                        last_seen: device.last_seen,
                    })
                    .collect(),
            },
            out,
        );
    }
    if devices.is_empty() {
        writeln!(out, "no paired devices")?;
        return Ok(());
    }
    let width = devices
        .iter()
        .map(|device| neutralize(&device.name).chars().count())
        .max()
        .unwrap_or(0)
        .max("NAME".len());
    writeln!(
        out,
        "{:<8}  {:<width$}  {:<16}  LAST SEEN",
        "ID", "NAME", "PAIRED"
    )?;
    for device in devices {
        writeln!(
            out,
            "{:<8}  {:<width$}  {:<16}  {}",
            device.id,
            neutralize(&device.name),
            local_time(device.paired_at),
            device
                .last_seen
                .map_or_else(|| "never".to_string(), local_time),
        )?;
    }
    Ok(())
}

/// `uniji device revoke`: `who` is a device's name or number.
///
/// # Errors
///
/// When no device answers to `who`, the store cannot be written, or `out` cannot be written.
pub fn revoke_device(store: &Path, who: &str, out: &mut impl Write) -> Result<()> {
    let Some(device) = DeviceStore::open(store)?.revoke(who)? else {
        return Err(crate::exit::no_device(who));
    };
    writeln!(
        out,
        "revoked {} ({}); its open connections close within a second",
        device.name, device.id
    )?;
    Ok(())
}

fn local_time(unix_seconds: u64) -> String {
    i64::try_from(unix_seconds)
        .ok()
        .and_then(|seconds| jiff::Timestamp::from_second(seconds).ok())
        .map_or_else(
            || unix_seconds.to_string(),
            |at| {
                at.to_zoned_datetime(jiff::tz::TimeZone::system())
                    .strftime("%Y-%m-%d %H:%M")
                    .to_string()
            },
        )
}

fn check_address(address: &str) -> Result<()> {
    let lowered = address.to_ascii_lowercase();
    let rest = lowered
        .strip_prefix("ws://")
        .or_else(|| lowered.strip_prefix("wss://"));
    if rest.is_none_or(|rest| host_of(rest).is_empty()) {
        bail!(
            "{address} is not an address a device can dial: write it as ws://HOST:PORT or wss://HOST"
        );
    }
    Ok(())
}

/// The host of what follows a URL's scheme, without its brackets, user or port.
pub(crate) fn host_of(after_scheme: &str) -> &str {
    let authority = after_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or_default();
    let authority = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    match authority.strip_prefix('[') {
        Some(bracketed) => bracketed.split_once(']').map_or("", |(host, _)| host),
        None => authority.split(':').next().unwrap_or_default(),
    }
}

fn warn_if_cleartext(address: &str, out: &mut impl Write) -> Result<()> {
    if travels_in_clear(address) {
        writeln!(
            out,
            "warning: {address} is plain ws:// to a host that is neither loopback nor on a \
             tailnet, so the pairing code and then the device's token cross the network \
             unencrypted; put the listener behind `tailscale serve` and pair with wss://"
        )?;
    }
    Ok(())
}

/// Tailscale's addresses: <https://tailscale.com/kb/1015/100.x-addresses>,
/// <https://tailscale.com/kb/1121/ipv6>.
fn travels_in_clear(address: &str) -> bool {
    let Some(rest) = address
        .get(..5)
        .filter(|scheme| scheme.eq_ignore_ascii_case("ws://"))
        .map(|_| &address[5..])
    else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host_port = authority.rsplit('@').next().unwrap_or_default();
    let host = match host_port.strip_prefix('[') {
        Some(bracketed) => bracketed.split(']').next().unwrap_or_default(),
        None => host_port.split(':').next().unwrap_or_default(),
    }
    .to_ascii_lowercase();
    let private = match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => {
            ip.is_loopback() || (ip.octets()[0] == 100 && ip.octets()[1] & 0xC0 == 64)
        }
        Ok(IpAddr::V6(ip)) => ip.is_loopback() || ip.segments()[..3] == [0xfd7a, 0x115c, 0xa1e0],
        Err(_) => {
            let host = host.trim_end_matches('.');
            host == "localhost" || host.ends_with(".localhost") || host.ends_with(".ts.net")
        }
    };
    !private
}

fn emit(link: &str, out: &mut impl Write) -> Result<()> {
    let code = QrCode::new(link.as_bytes()).context("encoding the link as a QR code")?;
    writeln!(out, "{link}")?;
    writeln!(
        out,
        "{}",
        code.render::<Dense1x2>().quiet_zone(true).build()
    )?;
    Ok(())
}

/// Replaces a translator's listener token, so every device pairs again with `pair`, the
/// command that prints its link.
///
/// # Errors
///
/// When the token cannot be written or `out` cannot be written.
pub fn rotate(token: &Path, pair: &str, out: &mut impl Write) -> Result<()> {
    ListenerToken::rotate(token)?;
    writeln!(
        out,
        "rotated {}; pair each device again with `{pair}`. Connections already open stay \
         open until the server restarts: restart it to close them.",
        token.display()
    )?;
    Ok(())
}

/// Where the daemon keeps its paired devices, creating the instance's directory.
pub(crate) fn devices_path(instance: &uniji_config::Instance) -> Result<PathBuf> {
    let dir = instance.data_dir();
    uniji_config::create_private_dir(dir).with_context(|| format!("creating {}", dir.display()))?;
    Ok(dir.join(uniji_server::devices::DEVICES_FILE))
}

/// The `wss://` address the daemon's tunnel answers at, for `uniji pair` with no address.
///
/// # Errors
///
/// When the daemon has not brought the tunnel up yet, or the file cannot be read.
pub fn tunnel_address(address_file: &Path) -> Result<String> {
    match written_tunnel_address(address_file)? {
        Some(address) => Ok(address),
        None if address_file.exists() => bail!("{} is empty", address_file.display()),
        None => bail!(
            "the daemon has not brought its tunnel up yet; is it running with `opentunnel.on` set? \
             Its log says why"
        ),
    }
}

/// The tunnel's address, or `None` while the daemon has not written one. Only a missing or
/// empty file means that; any other failure to read it is an error.
pub(crate) fn written_tunnel_address(address_file: &Path) -> Result<Option<String>> {
    match std::fs::read_to_string(address_file) {
        Ok(address) if !address.trim().is_empty() => Ok(Some(address.trim().to_owned())),
        Ok(_) => Ok(None),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("reading {}", address_file.display())),
    }
}
