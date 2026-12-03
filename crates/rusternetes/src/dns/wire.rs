//! The DNS message fields needed for authoritative replies. Forwarded replies
//! stay on the wire so we do not need to decode arbitrary DNS record types.

use std::net::IpAddr;

pub(super) const A: u16 = 1;
pub(super) const NS: u16 = 2;
pub(super) const CNAME: u16 = 5;
pub(super) const SOA: u16 = 6;
pub(super) const PTR: u16 = 12;
pub(super) const TXT: u16 = 16;
pub(super) const AAAA: u16 = 28;
pub(super) const SRV: u16 = 33;
const OPT: u16 = 41;
pub(super) const ANY: u16 = 255;
pub(super) const IN: u16 = 1;
pub(super) const HEADER: usize = 12;
pub(super) const NOERROR: u16 = 0;
pub(super) const FORMERR: u16 = 1;
pub(super) const SERVFAIL: u16 = 2;
pub(super) const NXDOMAIN: u16 = 3;
pub(super) const NOTIMP: u16 = 4;
pub(super) const REFUSED: u16 = 5;
pub(super) const BADVERS: u16 = 16;
const QR: u16 = 0x8000;
const TC: u16 = 0x0200;
const UDP_CAP: u16 = 1232;
const TTL: u32 = 5;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Question {
    // Preserve the client's case in the echoed question (0x20 randomization).
    pub name: String,
    pub kind: u16,
    pub class: u16,
}

pub(super) struct Query {
    pub id: u16,
    pub flags: u16,
    pub question: Question,
    pub udp_size: Option<u16>,
    pub edns_version: u8,
}

impl Query {
    pub fn parse(packet: &[u8]) -> Option<Self> {
        let id = number(packet, 0)?;
        let flags = number(packet, 2)?;
        if packet.len() < HEADER || flags & QR != 0 || number(packet, 4)? != 1 {
            return None;
        }

        let mut pos = HEADER;
        let question = question(packet, &mut pos)?;
        let mut query = Self {
            id,
            flags,
            question,
            udp_size: None,
            edns_version: 0,
        };
        for section in [6, 8, 10] {
            for _ in 0..number(packet, section)? {
                let owner = name(packet, &mut pos)?;
                let kind = number(packet, pos)?;
                let size = number(packet, pos + 8)? as usize;
                if kind == OPT {
                    if section != 10 || !owner.is_empty() || query.udp_size.is_some() {
                        return None;
                    }
                    query.udp_size = Some(number(packet, pos + 2)?.clamp(512, UDP_CAP));
                    query.edns_version = *packet.get(pos + 5)?;
                }
                pos += 10 + size;
                if pos > packet.len() {
                    return None;
                }
            }
        }
        (pos == packet.len()).then_some(query)
    }

    pub fn opcode(&self) -> u16 {
        self.flags & 0x7800
    }

    pub fn udp_limit(&self) -> usize {
        self.udp_size.unwrap_or(512) as usize
    }

    pub fn matches_response(&self, packet: &[u8]) -> bool {
        let mut pos = HEADER;
        number(packet, 0) == Some(self.id)
            && number(packet, 2).is_some_and(|f| f & QR != 0 && f & 0x7800 == self.opcode())
            && number(packet, 4) == Some(1)
            && question(packet, &mut pos).is_some_and(|q| {
                q.name.eq_ignore_ascii_case(&self.question.name)
                    && q.kind == self.question.kind
                    && q.class == self.question.class
            })
    }
}

pub(super) fn number(packet: &[u8], offset: usize) -> Option<u16> {
    Some(u16::from_be_bytes(
        packet.get(offset..offset + 2)?.try_into().ok()?,
    ))
}

fn question(packet: &[u8], pos: &mut usize) -> Option<Question> {
    let name = name(packet, pos)?;
    let kind = number(packet, *pos)?;
    let class = number(packet, *pos + 2)?;
    *pos += 4;
    Some(Question { name, kind, class })
}

pub(super) fn name(packet: &[u8], pos: &mut usize) -> Option<String> {
    let mut cursor = *pos;
    let mut end = None;
    let mut out = String::new();
    let mut jumps = 0;
    loop {
        let size = *packet.get(cursor)?;
        if size & 0xc0 == 0xc0 {
            let target = (number(packet, cursor)? & 0x3fff) as usize;
            if target < HEADER || target >= cursor || jumps >= 128 {
                return None;
            }
            end.get_or_insert(cursor + 2);
            cursor = target;
            jumps += 1;
        } else if size == 0 {
            *pos = end.unwrap_or(cursor + 1);
            return Some(out);
        } else if size <= 63 {
            let label = packet.get(cursor + 1..cursor + 1 + size as usize)?;
            if !label.iter().all(|&b| b.is_ascii_graphic() && b != b'.') {
                return None;
            }
            if !out.is_empty() {
                out.push('.');
            }
            out.push_str(std::str::from_utf8(label).ok()?);
            if out.len() > 253 {
                return None;
            }
            cursor += 1 + size as usize;
        } else {
            return None;
        }
    }
}

pub(super) fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 253
        && name.split('.').all(|label| {
            !label.is_empty() && label.len() <= 63 && label.bytes().all(|b| b.is_ascii_graphic())
        })
}

pub(super) fn put_name(out: &mut Vec<u8>, name: &str) {
    if !name.is_empty() {
        for label in name.split('.') {
            out.push(label.len() as u8);
            out.extend(label.as_bytes());
        }
    }
    out.push(0);
}

pub(super) fn put_u16(out: &mut Vec<u8>, value: u16) {
    out.extend(value.to_be_bytes());
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Data {
    Address(IpAddr),
    Cname(String),
    Ns(String),
    Ptr(String),
    Srv(u16, String),
    Txt(&'static str),
    Soa { ns: String, contact: String },
}

impl Data {
    pub fn kind(&self) -> u16 {
        match self {
            Self::Address(IpAddr::V4(_)) => A,
            Self::Address(IpAddr::V6(_)) => AAAA,
            Self::Cname(_) => CNAME,
            Self::Ns(_) => NS,
            Self::Ptr(_) => PTR,
            Self::Srv(..) => SRV,
            Self::Txt(_) => TXT,
            Self::Soa { .. } => SOA,
        }
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::Address(IpAddr::V4(ip)) => out.extend(ip.octets()),
            Self::Address(IpAddr::V6(ip)) => out.extend(ip.octets()),
            Self::Cname(name) | Self::Ns(name) | Self::Ptr(name) => put_name(out, name),
            Self::Srv(port, target) => {
                put_u16(out, 0);
                put_u16(out, 100);
                put_u16(out, *port);
                put_name(out, target);
            }
            Self::Txt(txt) => {
                out.push(txt.len() as u8);
                out.extend(txt.as_bytes());
            }
            Self::Soa { ns, contact } => {
                put_name(out, ns);
                put_name(out, contact);
                for value in [1u32, 7200, 1800, 86400, TTL] {
                    out.extend(value.to_be_bytes());
                }
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Reply<'a> {
    pub code: u16,
    pub authoritative: bool,
    pub answers: Vec<(&'a str, &'a Data)>,
    pub authority: Vec<(&'a str, &'a Data)>,
    pub additional: Vec<(&'a str, &'a Data)>,
}

impl Reply<'_> {
    pub fn encode(&self, query: &Query, tcp: bool) -> Vec<u8> {
        let mut out = vec![0; HEADER];
        out[..2].copy_from_slice(&query.id.to_be_bytes());
        // Echo Opcode, RD, CD; set QR, RA, and AA for locally owned names.
        let mut flags = QR | 0x0080 | (query.flags & 0x7910) | (self.code & 0xf);
        if self.authoritative {
            flags |= 0x0400;
        }
        out[5] = 1;
        put_name(&mut out, &query.question.name);
        put_u16(&mut out, query.question.kind);
        put_u16(&mut out, query.question.class);

        let limit = if tcp {
            u16::MAX as usize
        } else {
            query.udp_limit()
        };
        let question_end = out.len();
        let opt_size = if query.udp_size.is_some() { 11 } else { 0 };
        'sections: for (i, section) in [&self.answers, &self.authority, &self.additional]
            .into_iter()
            .enumerate()
        {
            let mut count = 0u16;
            for (owner, data) in section {
                let start = out.len();
                if owner.eq_ignore_ascii_case(&query.question.name) {
                    put_u16(&mut out, 0xc000 | HEADER as u16);
                } else {
                    put_name(&mut out, owner);
                }
                put_u16(&mut out, data.kind());
                put_u16(&mut out, IN);
                out.extend(TTL.to_be_bytes());
                let len_pos = out.len();
                put_u16(&mut out, 0);
                data.write(&mut out);
                let size = (out.len() - len_pos - 2) as u16;
                out[len_pos..len_pos + 2].copy_from_slice(&size.to_be_bytes());
                if out.len() + opt_size > limit {
                    if i < 2 {
                        // An answer/authority RRset must not be cut in half.
                        out.truncate(question_end);
                        out[6..HEADER].fill(0);
                        flags |= TC;
                    } else {
                        // Additional records are optional.
                        out.truncate(start);
                        out[10..12].copy_from_slice(&count.to_be_bytes());
                    }
                    break 'sections;
                }
                count += 1;
            }
            let offset = 6 + i * 2;
            out[offset..offset + 2].copy_from_slice(&count.to_be_bytes());
        }

        if query.udp_size.is_some() {
            let n = number(&out, 10).unwrap() + 1;
            out[10..12].copy_from_slice(&n.to_be_bytes());
            out.push(0);
            put_u16(&mut out, OPT);
            put_u16(&mut out, UDP_CAP);
            out.extend([(self.code >> 4) as u8, 0, 0, 0, 0, 0]);
        }
        out[2..4].copy_from_slice(&flags.to_be_bytes());
        out
    }
}

pub(super) fn format_error(packet: &[u8]) -> Option<Vec<u8>> {
    let id = number(packet, 0)?;
    let flags = number(packet, 2)?;
    if flags & QR != 0 {
        return None;
    }
    let mut out = vec![0; HEADER];
    out[..2].copy_from_slice(&id.to_be_bytes());
    out[2..4].copy_from_slice(&(QR | (flags & 0x7900) | FORMERR).to_be_bytes());
    Some(out)
}
