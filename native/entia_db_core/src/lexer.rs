//! Lexer del testo EAL.

use crate::error::{Error, Phase, Pos, Result};
use crate::value::limits;

#[derive(Debug, Clone, PartialEq)]
pub enum Tok {
    Ident(String),
    Param(String),
    Str(String),
    Int(u64),
    Float(f64),
    LParen,
    RParen,
    Comma,
    Dot,
    Semi,
    Star,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Plus,
    Minus,
    Slash,
    Eof,
}

impl Tok {
    pub fn describe(&self) -> String {
        match self {
            Tok::Ident(s) => format!("`{s}`"),
            Tok::Param(s) => format!("`${s}`"),
            Tok::Str(s) => format!("string {s:?}"),
            Tok::Int(i) => format!("number {i}"),
            Tok::Float(x) => format!("number {x}"),
            Tok::LParen => "`(`".into(),
            Tok::RParen => "`)`".into(),
            Tok::Comma => "`,`".into(),
            Tok::Dot => "`.`".into(),
            Tok::Semi => "`;`".into(),
            Tok::Star => "`*`".into(),
            Tok::Eq => "`=`".into(),
            Tok::Ne => "`!=`".into(),
            Tok::Lt => "`<`".into(),
            Tok::Le => "`<=`".into(),
            Tok::Gt => "`>`".into(),
            Tok::Ge => "`>=`".into(),
            Tok::Plus => "`+`".into(),
            Tok::Minus => "`-`".into(),
            Tok::Slash => "`/`".into(),
            Tok::Eof => "end of input".into(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Token {
    pub tok: Tok,
    pub pos: Pos,
    /// Intervallo in byte nel sorgente, escluso il separatore successivo.
    pub start: usize,
    pub end: usize,
}

fn syntax(msg: impl Into<String>, pos: Pos) -> Error {
    Error::new("syntax_error", Phase::Parse, msg).at(pos)
}

pub fn tokenize(src: &str) -> Result<Vec<Token>> {
    if src.len() > limits::MAX_TEXT_BYTES {
        return Err(Error::new(
            "limit_exceeded",
            Phase::Parse,
            format!("action text is limited to {} bytes", limits::MAX_TEXT_BYTES),
        ));
    }
    let chars: Vec<char> = src.chars().collect();
    let mut out = Vec::new();
    let (mut i, mut line, mut col) = (0usize, 1u32, 1u32);

    let mut offset = 0;
    macro_rules! bump {
        () => {{
            if chars[i] == '\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
            offset += chars[i].len_utf8();
            i += 1;
        }};
    }

    while i < chars.len() {
        let c = chars[i];
        let token_start = offset;
        let pos = Pos { line, column: col };
        if c.is_whitespace() {
            bump!();
            continue;
        }
        if c == '-' && chars.get(i + 1) == Some(&'-') {
            while i < chars.len() && chars[i] != '\n' {
                bump!();
            }
            continue;
        }
        if c.is_ascii_alphabetic() || c == '_' || c == '$' {
            let is_param = c == '$';
            if is_param {
                bump!();
            }
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                bump!();
            }
            let word: String = chars[start..i].iter().collect();
            if word.is_empty() || word.starts_with(|ch: char| ch.is_ascii_digit()) {
                return Err(syntax("expected a parameter name after `$`", pos));
            }
            out.push(Token {
                tok: if is_param { Tok::Param(word) } else { Tok::Ident(word) },
                pos,
                start: token_start,
                end: offset,
            });
            continue;
        }
        if c.is_ascii_digit() {
            let start = i;
            while i < chars.len() && chars[i].is_ascii_digit() {
                bump!();
            }
            let mut is_float = false;
            if i + 1 < chars.len() && chars[i] == '.' && chars[i + 1].is_ascii_digit() {
                is_float = true;
                bump!();
                while i < chars.len() && chars[i].is_ascii_digit() {
                    bump!();
                }
            }
            if i < chars.len() && (chars[i].is_ascii_alphabetic() || chars[i] == '_') {
                return Err(syntax("invalid number literal", pos));
            }
            let text: String = chars[start..i].iter().collect();
            let tok =
                if is_float {
                    let x: f64 = text.parse().map_err(|_| syntax("invalid number literal", pos))?;
                    if !x.is_finite() {
                        return Err(Error::new("out_of_range", Phase::Parse, "float literal out of range").at(pos));
                    }
                    Tok::Float(x)
                } else {
                    Tok::Int(text.parse().map_err(|_| {
                        Error::new("out_of_range", Phase::Parse, "integer literal out of range").at(pos)
                    })?)
                };
            out.push(Token {
                tok,
                pos,
                start: token_start,
                end: offset,
            });
            continue;
        }
        if c == '"' {
            bump!();
            let mut s = String::new();
            loop {
                if i >= chars.len() {
                    return Err(syntax("unterminated string", pos));
                }
                let ch = chars[i];
                bump!();
                match ch {
                    '"' => break,
                    '\\' => {
                        if i >= chars.len() {
                            return Err(syntax("unterminated string", pos));
                        }
                        let esc = chars[i];
                        let epos = Pos { line, column: col };
                        bump!();
                        s.push(match esc {
                            '"' => '"',
                            '\\' => '\\',
                            'n' => '\n',
                            't' => '\t',
                            'r' => '\r',
                            other => return Err(syntax(format!("unknown escape `\\{other}`"), epos)),
                        });
                    }
                    other => s.push(other),
                }
            }
            if s.len() > limits::MAX_STRING_BYTES {
                return Err(Error::new("limit_exceeded", Phase::Parse, "string literal too long").at(pos));
            }
            out.push(Token {
                tok: Tok::Str(s),
                pos,
                start: token_start,
                end: offset,
            });
            continue;
        }
        let next = chars.get(i + 1).copied();
        let (tok, width) = match (c, next) {
            ('(', _) => (Tok::LParen, 1),
            (')', _) => (Tok::RParen, 1),
            (',', _) => (Tok::Comma, 1),
            ('.', _) => (Tok::Dot, 1),
            (';', _) => (Tok::Semi, 1),
            ('*', _) => (Tok::Star, 1),
            ('+', _) => (Tok::Plus, 1),
            ('-', _) => (Tok::Minus, 1),
            ('/', _) => (Tok::Slash, 1),
            ('=', Some('=')) => (Tok::Eq, 2),
            ('=', _) => (Tok::Eq, 1),
            ('!', Some('=')) => (Tok::Ne, 2),
            ('<', Some('>')) => (Tok::Ne, 2),
            ('<', Some('=')) => (Tok::Le, 2),
            ('<', _) => (Tok::Lt, 1),
            ('>', Some('=')) => (Tok::Ge, 2),
            ('>', _) => (Tok::Gt, 1),
            ('\'', _) => return Err(syntax("strings use double quotes, found `'`", pos)),
            ('&' | '|', _) => return Err(syntax(format!("use `AND` or `OR`, found `{c}`"), pos)),
            _ => return Err(syntax(format!("unexpected character `{c}`"), pos)),
        };
        for _ in 0..width {
            bump!();
        }
        out.push(Token {
            tok,
            pos,
            start: token_start,
            end: offset,
        });
    }
    out.push(Token {
        tok: Tok::Eof,
        start: offset,
        end: offset,
        pos: Pos { line, column: col },
    });
    Ok(out)
}
