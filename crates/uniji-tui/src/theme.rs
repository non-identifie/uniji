//! Colours as named roles. A role has a 24-bit and a 256-colour value for each
//! ground, the dark one the default scheme, and one of the sixteen ANSI
//! colours, which the terminal's own theme draws on either.

use ratatui::style::{Color, Modifier, Style};

use crate::capabilities::{Capabilities, Colour, Ground};

/// What a span of text is, which decides how it is drawn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Role {
    /// A chord, and the row a list has the keyboard on.
    Accent,
    /// Secondary text.
    Dim,
    /// The words of the working line, drawn as `Dim` where nothing moves them.
    Ripple,
    /// What a row says under its title, and a count.
    Faint,
    /// A separator, and a lamp with nothing to say.
    Ghost,
    /// Something that did not complete.
    Failure,
    /// A session blocked on a person.
    Attention,
    /// A running turn, or background work still open.
    Working,
    /// A turn end no client has read.
    Unread,
    /// Code set in prose.
    Code,
    /// A line a change added.
    Added,
    /// A line a change removed.
    Removed,
}

/// The ground a 24-bit or 256-colour scheme is picked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Tone {
    Dark,
    Light,
}

/// The colours a frame is drawn in: the depth the terminal kept, and at 256
/// colours and deeper the ground they are picked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scheme {
    Off,
    Ansi16,
    Indexed256(Tone),
    TrueColor(Tone),
}

impl Capabilities {
    /// A background the terminal did not report, or a mid one no scheme holds
    /// on, leaves only the sixteen colours, whose values its theme picks.
    pub(crate) const fn scheme(self) -> Scheme {
        let tone = match self.background {
            Some(Ground::Dark) => Tone::Dark,
            Some(Ground::Light) => Tone::Light,
            Some(Ground::Mid) | None => return self.shallow(),
        };
        match self.colour {
            Colour::Indexed256 => Scheme::Indexed256(tone),
            Colour::TrueColor => Scheme::TrueColor(tone),
            Colour::Off | Colour::Ansi16 => self.shallow(),
        }
    }

    const fn shallow(self) -> Scheme {
        match self.colour {
            Colour::Off => Scheme::Off,
            _ => Scheme::Ansi16,
        }
    }
}

const fn rgb(hex: u32) -> Color {
    let [_, red, green, blue] = hex.to_be_bytes();
    Color::Rgb(red, green, blue)
}

/// A colour at 24 bits and at 256 colours.
struct Deep(u32, u8);

impl Deep {
    const fn at(&self, scheme: Scheme) -> Color {
        match scheme {
            Scheme::TrueColor(_) => rgb(self.0),
            Scheme::Indexed256(_) => Color::Indexed(self.1),
            Scheme::Off | Scheme::Ansi16 => Color::Reset,
        }
    }
}

impl Role {
    const fn deep(self, tone: Tone) -> Deep {
        match (self, tone) {
            (Self::Accent, Tone::Dark) => Deep(0x60_a5_fa, 75),
            (Self::Accent, Tone::Light) => Deep(0x1d_4e_d8, 25),
            (Self::Dim | Self::Ripple, Tone::Dark) => Deep(0xa3_a3_a3, 248),
            (Self::Dim | Self::Ripple, Tone::Light) => Deep(0x40_40_40, 238),
            (Self::Faint, Tone::Dark) => Deep(0x82_82_82, 244),
            (Self::Faint, Tone::Light) => Deep(0x4d_4d_4d, 239),
            (Self::Ghost, Tone::Dark) => Deep(0x5e_5e_5e, 59),
            (Self::Ghost, Tone::Light) => Deep(0x5c_5c_5c, 240),
            (Self::Failure, Tone::Dark) => Deep(0xf8_71_71, 210),
            (Self::Failure, Tone::Light) => Deep(0xb9_1c_1c, 124),
            (Self::Attention, Tone::Dark) => Deep(0xfb_bf_24, 214),
            (Self::Attention, Tone::Light) => Deep(0x92_40_0e, 58),
            (Self::Working, Tone::Dark) => Deep(0x22_d3_ee, 45),
            (Self::Working, Tone::Light) => Deep(0x15_5e_75, 24),
            (Self::Unread, Tone::Dark) => Deep(0x25_63_eb, 27),
            (Self::Unread, Tone::Light) => Deep(0x1e_3a_8a, 18),
            (Self::Code, Tone::Dark) => Deep(0x86_ef_ac, 121),
            (Self::Code, Tone::Light) => Deep(0x06_5f_46, 23),
            (Self::Added, Tone::Dark) => Deep(0x4a_de_80, 78),
            (Self::Added, Tone::Light) => Deep(0x16_65_34, 22),
            (Self::Removed, Tone::Dark) => Deep(0xfb_71_85, 204),
            (Self::Removed, Tone::Light) => Deep(0x9f_12_39, 125),
        }
    }

    const fn ansi(self) -> Color {
        match self {
            Self::Accent | Self::Unread => Color::Blue,
            Self::Dim | Self::Ripple | Self::Faint | Self::Ghost => Color::DarkGray,
            Self::Failure | Self::Removed => Color::Red,
            Self::Attention => Color::Yellow,
            Self::Working => Color::Cyan,
            Self::Code | Self::Added => Color::Green,
        }
    }

    pub(crate) fn style(self, scheme: Scheme) -> Style {
        let colour = match scheme {
            Scheme::Off => return Style::new(),
            Scheme::Ansi16 => self.ansi(),
            Scheme::Indexed256(tone) | Scheme::TrueColor(tone) => self.deep(tone).at(scheme),
        };
        Style::new().fg(colour)
    }
}

/// The thinking ramp's stops, which mean only *a turn is running*.
pub(crate) const RAMP: usize = 6;

/// The identity mark's stops, which the wordmark takes.
pub(crate) const STOPS: usize = 7;

const RAMP_DARK: [Deep; RAMP] = [
    Deep(0x60_a5_fa, 75),
    Deep(0x22_d3_ee, 45),
    Deep(0x4a_de_80, 78),
    Deep(0xfa_cc_15, 220),
    Deep(0xfb_92_3c, 209),
    Deep(0xf8_71_71, 210),
];
const RAMP_LIGHT: [Deep; RAMP] = [
    Deep(0x1d_4e_d8, 26),
    Deep(0x0e_74_90, 30),
    Deep(0x15_80_3d, 28),
    Deep(0xa1_62_07, 136),
    Deep(0xc2_41_0c, 166),
    Deep(0xb9_1c_1c, 124),
];
const RAMP_ANSI: [Color; RAMP] = [
    Color::Blue,
    Color::Cyan,
    Color::Green,
    Color::Yellow,
    Color::LightRed,
    Color::Red,
];

const STOPS_DARK: [Deep; STOPS] = [
    Deep(0xf8_71_71, 210),
    Deep(0xfb_92_3c, 209),
    Deep(0xfa_cc_15, 220),
    Deep(0x4a_de_80, 78),
    Deep(0x60_a5_fa, 75),
    Deep(0x81_8c_f8, 105),
    Deep(0xc0_84_fc, 177),
];
const STOPS_LIGHT: [Deep; STOPS] = [
    Deep(0xb9_1c_1c, 124),
    Deep(0xc2_41_0c, 166),
    Deep(0xa1_62_07, 136),
    Deep(0x15_80_3d, 28),
    Deep(0x1d_4e_d8, 26),
    Deep(0x43_38_ca, 61),
    Deep(0x7e_22_ce, 91),
];
const STOPS_ANSI: [Color; STOPS] = [
    Color::Red,
    Color::LightRed,
    Color::Yellow,
    Color::Green,
    Color::Blue,
    Color::LightBlue,
    Color::Magenta,
];

fn stop_style(dark: &[Deep], light: &[Deep], ansi: &[Color], at: usize, scheme: Scheme) -> Style {
    let colour = match scheme {
        Scheme::Off => return Style::new(),
        Scheme::Ansi16 => ansi[at],
        Scheme::Indexed256(Tone::Dark) | Scheme::TrueColor(Tone::Dark) => dark[at].at(scheme),
        Scheme::Indexed256(Tone::Light) | Scheme::TrueColor(Tone::Light) => light[at].at(scheme),
    };
    Style::new().fg(colour)
}

/// One step of the thinking ramp, counted round it.
pub(crate) fn thinking(step: usize, scheme: Scheme) -> Style {
    stop_style(&RAMP_DARK, &RAMP_LIGHT, &RAMP_ANSI, step % RAMP, scheme)
}

/// One of the identity mark's stops, the last for any past it.
pub(crate) fn mark(stop: usize, scheme: Scheme) -> Style {
    stop_style(
        &STOPS_DARK,
        &STOPS_LIGHT,
        &STOPS_ANSI,
        stop.min(STOPS - 1),
        scheme,
    )
}

/// Reversed, so the selection reads with no colour too.
pub(crate) fn selected(scheme: Scheme) -> Style {
    Role::Accent.style(scheme).add_modifier(Modifier::REVERSED)
}

/// What a person said. Reversed under `NO_COLOR`, so it is told from the reply.
pub(crate) fn prompt(scheme: Scheme) -> Style {
    let (fg, bg) = match scheme {
        Scheme::Off => return Style::new().add_modifier(Modifier::REVERSED),
        Scheme::Ansi16 => (Color::Black, Color::Blue),
        Scheme::Indexed256(Tone::Dark) | Scheme::TrueColor(Tone::Dark) => (
            Deep(0x0a_0a_0a, 232).at(scheme),
            Role::Accent.deep(Tone::Dark).at(scheme),
        ),
        Scheme::Indexed256(Tone::Light) | Scheme::TrueColor(Tone::Light) => (
            Deep(0xff_ff_ff, 231).at(scheme),
            Role::Accent.deep(Tone::Light).at(scheme),
        ),
    };
    Style::new().fg(fg).bg(bg)
}

/// Sixteen colours hold no step above the ground, so a panel has no fill there.
/// A light panel sets its ink: a terminal's default ink is picked for its
/// ground, and the fill is not that.
pub(crate) fn panel(scheme: Scheme) -> Style {
    match scheme {
        Scheme::Off | Scheme::Ansi16 => Style::new(),
        Scheme::Indexed256(Tone::Dark) | Scheme::TrueColor(Tone::Dark) => {
            Style::new().bg(Deep(0x17_17_17, 234).at(scheme))
        }
        Scheme::Indexed256(Tone::Light) | Scheme::TrueColor(Tone::Light) => Style::new()
            .fg(Deep(0x17_17_17, 234).at(scheme))
            .bg(Deep(0xf5_f5_f5, 255).at(scheme)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capabilities::LIGHT_FLOOR;

    const ROLES: [Role; 11] = [
        Role::Accent,
        Role::Dim,
        Role::Faint,
        Role::Ghost,
        Role::Failure,
        Role::Attention,
        Role::Working,
        Role::Unread,
        Role::Code,
        Role::Added,
        Role::Removed,
    ];

    fn shown(colour: Option<Color>) -> (u8, u8, u8) {
        const CUBE: [u8; 6] = [0, 95, 135, 175, 215, 255];
        match colour {
            Some(Color::Rgb(red, green, blue)) => (red, green, blue),
            Some(Color::Indexed(grey @ 232..)) => {
                let level = 8 + 10 * (grey - 232);
                (level, level, level)
            }
            Some(Color::Indexed(cube @ 16..=231)) => {
                let at = usize::from(cube - 16);
                (CUBE[at / 36], CUBE[at / 6 % 6], CUBE[at % 6])
            }
            other => panic!("{other:?} is not in the 24-bit or 256-colour palette"),
        }
    }

    fn luminance((red, green, blue): (u8, u8, u8)) -> f64 {
        let linear = |channel: u8| {
            let channel = f64::from(channel) / 255.0;
            if channel <= 0.040_45 {
                channel / 12.92
            } else {
                ((channel + 0.055) / 1.055).powf(2.4)
            }
        };
        0.0722f64.mul_add(
            linear(blue),
            0.2126f64.mul_add(linear(red), 0.7152 * linear(green)),
        )
    }

    fn contrast(one: f64, other: f64) -> f64 {
        (one.max(other) + 0.05) / (one.min(other) + 0.05)
    }

    #[test]
    fn every_role_and_fill_reads_on_a_light_ground() {
        for scheme in [
            Scheme::TrueColor(Tone::Light),
            Scheme::Indexed256(Tone::Light),
        ] {
            let fill = panel(scheme);
            let behind = [
                ("the darkest light ground", LIGHT_FLOOR),
                ("white", 1.0),
                ("a panel", luminance(shown(fill.bg))),
            ];
            for role in ROLES {
                let ink = luminance(shown(role.style(scheme).fg));
                for (what, ground) in behind {
                    let ratio = contrast(ink, ground);
                    assert!(ratio >= 4.5, "{scheme:?} {role:?} on {what}: {ratio:.2}");
                }
            }
            for (fill, what) in [(fill, "a panel"), (prompt(scheme), "a prompt")] {
                let ratio = contrast(luminance(shown(fill.fg)), luminance(shown(fill.bg)));
                assert!(ratio >= 4.5, "{scheme:?} ink on {what}: {ratio:.2}");
            }
        }
    }

    const DEEP: [Scheme; 4] = [
        Scheme::TrueColor(Tone::Dark),
        Scheme::TrueColor(Tone::Light),
        Scheme::Indexed256(Tone::Dark),
        Scheme::Indexed256(Tone::Light),
    ];

    fn distinct(colours: impl Iterator<Item = Option<Color>>) -> bool {
        let colours: Vec<_> = colours.collect();
        colours
            .iter()
            .enumerate()
            .all(|(at, colour)| colour.is_some() && !colours[..at].contains(colour))
    }

    #[test]
    fn the_ramp_and_the_stops_are_distinct_at_every_depth() {
        for scheme in DEEP {
            assert!(
                distinct((0..RAMP).map(|step| thinking(step, scheme).fg)),
                "{scheme:?} ramp"
            );
            assert!(
                distinct((0..STOPS).map(|stop| mark(stop, scheme).fg)),
                "{scheme:?} stops"
            );
        }
        assert!(distinct(
            (0..RAMP).map(|step| thinking(step, Scheme::Ansi16).fg)
        ));
    }

    #[test]
    fn no_color_draws_neither() {
        assert_eq!(thinking(3, Scheme::Off), Style::new());
        assert_eq!(mark(6, Scheme::Off), Style::new());
    }

    #[test]
    fn the_light_ramp_reads_on_white() {
        for scheme in [
            Scheme::TrueColor(Tone::Light),
            Scheme::Indexed256(Tone::Light),
        ] {
            let inks = (0..RAMP)
                .map(|step| thinking(step, scheme).fg)
                .chain((0..STOPS).map(|stop| mark(stop, scheme).fg));
            for ink in inks {
                let ratio = contrast(luminance(shown(ink)), 1.0);
                assert!(ratio >= 3.0, "{scheme:?} {ink:?} on white: {ratio:.2}");
            }
        }
    }

    #[test]
    fn an_unreported_or_mid_background_draws_in_sixteen_colours() {
        let unreported = Capabilities {
            colour: Colour::TrueColor,
            ..Capabilities::FLOOR
        };
        assert_eq!(unreported.scheme(), Scheme::Ansi16);
        let mid = Capabilities {
            background: Some(Ground::Mid),
            ..unreported
        };
        assert_eq!(mid.scheme(), Scheme::Ansi16);
        let light = Capabilities {
            background: Some(Ground::Light),
            ..unreported
        };
        assert_eq!(light.scheme(), Scheme::TrueColor(Tone::Light));
        let no_color = Capabilities {
            colour: Colour::Off,
            ..light
        };
        assert_eq!(no_color.scheme(), Scheme::Off);
    }
}
