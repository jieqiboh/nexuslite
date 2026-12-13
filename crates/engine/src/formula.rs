//! A tiny formula language for built values.
//!
//! ```text
//! expr    := term (('+' | '-') term)*
//! term    := unary (('*' | '/') unary)*
//! unary   := '-' unary | primary
//! primary := NUMBER | '{{' TOPIC '}}' | '(' expr ')'
//! ```
//!
//! Formulas are parsed once when the rulebook loads, so a bad formula is a
//! validation error instead of a surprise at publish time. Evaluation returns
//! `None` if any input is missing or the result is not finite (for example a
//! divide by zero): the publisher skips that cycle rather than sending junk.

use std::fmt;

use crate::types::Topic;

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    Num(f64),
    Input(Topic),
    Neg(Box<Expr>),
    Bin(Box<Expr>, Op, Box<Expr>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Add,
    Sub,
    Mul,
    Div,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub pos: usize,
    pub msg: String,
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at position {}", self.msg, self.pos)
    }
}

impl std::error::Error for ParseError {}

/// A parsed formula plus its original text.
#[derive(Debug, Clone, PartialEq)]
pub struct Formula {
    pub text: String,
    pub expr: Expr,
}

impl Formula {
    pub fn parse(text: &str) -> Result<Self, ParseError> {
        let mut p = Parser { s: text.as_bytes(), pos: 0 };
        let expr = p.expr()?;
        p.ws();
        if p.pos != p.s.len() {
            return Err(p.err("unexpected input"));
        }
        Ok(Self { text: text.to_string(), expr })
    }

    /// Every topic the formula reads, in order of first appearance.
    pub fn inputs(&self) -> Vec<Topic> {
        fn walk(e: &Expr, out: &mut Vec<Topic>) {
            match e {
                Expr::Num(_) => {}
                Expr::Input(t) => {
                    if !out.contains(t) {
                        out.push(t.clone())
                    }
                }
                Expr::Neg(a) => walk(a, out),
                Expr::Bin(a, _, b) => {
                    walk(a, out);
                    walk(b, out);
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.expr, &mut out);
        out
    }

    /// `None` if an input is missing or the result is not finite.
    pub fn eval(&self, input: &impl Fn(&Topic) -> Option<f64>) -> Option<f64> {
        fn go(e: &Expr, input: &impl Fn(&Topic) -> Option<f64>) -> Option<f64> {
            Some(match e {
                Expr::Num(n) => *n,
                Expr::Input(t) => input(t)?,
                Expr::Neg(a) => -go(a, input)?,
                Expr::Bin(a, op, b) => {
                    let (a, b) = (go(a, input)?, go(b, input)?);
                    match op {
                        Op::Add => a + b,
                        Op::Sub => a - b,
                        Op::Mul => a * b,
                        Op::Div => a / b,
                    }
                }
            })
        }
        go(&self.expr, input).filter(|v| v.is_finite())
    }
}

struct Parser<'a> {
    s: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    fn err(&self, msg: &str) -> ParseError {
        ParseError { pos: self.pos, msg: msg.to_string() }
    }

    fn ws(&mut self) {
        while self.pos < self.s.len() && self.s[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&mut self) -> Option<u8> {
        self.ws();
        self.s.get(self.pos).copied()
    }

    fn expr(&mut self) -> Result<Expr, ParseError> {
        let mut lhs = self.term()?;
        while let Some(c @ (b'+' | b'-')) = self.peek() {
            self.pos += 1;
            let op = if c == b'+' { Op::Add } else { Op::Sub };
            lhs = Expr::Bin(Box::new(lhs), op, Box::new(self.term()?));
        }
        Ok(lhs)
    }

    fn term(&mut self) -> Result<Expr, ParseError> {
        let mut lhs = self.unary()?;
        while let Some(c @ (b'*' | b'/')) = self.peek() {
            self.pos += 1;
            let op = if c == b'*' { Op::Mul } else { Op::Div };
            lhs = Expr::Bin(Box::new(lhs), op, Box::new(self.unary()?));
        }
        Ok(lhs)
    }

    fn unary(&mut self) -> Result<Expr, ParseError> {
        if self.peek() == Some(b'-') {
            self.pos += 1;
            return Ok(Expr::Neg(Box::new(self.unary()?)));
        }
        self.primary()
    }

    fn primary(&mut self) -> Result<Expr, ParseError> {
        match self.peek() {
            Some(b'(') => {
                self.pos += 1;
                let e = self.expr()?;
                if self.peek() != Some(b')') {
                    return Err(self.err("expected ')'"));
                }
                self.pos += 1;
                Ok(e)
            }
            Some(b'{') => {
                if !self.s[self.pos..].starts_with(b"{{") {
                    return Err(self.err("expected '{{'"));
                }
                let start = self.pos + 2;
                let Some(len) = self.s[start..].windows(2).position(|w| w == b"}}") else {
                    return Err(self.err("unclosed '{{'"));
                };
                let name = std::str::from_utf8(&self.s[start..start + len]).unwrap_or("").trim();
                if name.is_empty() {
                    return Err(self.err("empty placeholder"));
                }
                self.pos = start + len + 2;
                Ok(Expr::Input(Topic::from(name)))
            }
            Some(c) if c.is_ascii_digit() || c == b'.' => {
                let start = self.pos;
                while self.pos < self.s.len() && (self.s[self.pos].is_ascii_digit() || self.s[self.pos] == b'.') {
                    self.pos += 1;
                }
                let text = std::str::from_utf8(&self.s[start..self.pos]).unwrap_or("");
                text.parse::<f64>().map(Expr::Num).map_err(|_| ParseError { pos: start, msg: format!("bad number '{text}'") })
            }
            Some(_) => Err(self.err("unexpected character")),
            None => Err(self.err("unexpected end of formula")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn vals(pairs: &[(&str, f64)]) -> impl Fn(&Topic) -> Option<f64> {
        let m: HashMap<Topic, f64> = pairs.iter().map(|(k, v)| (Topic::from(*k), *v)).collect();
        move |t| m.get(t).copied()
    }

    #[test]
    fn spread_from_the_worked_example() {
        let f = Formula::parse("{{MKT.USSFVF2}} - {{MKT.USSFVF1}}").unwrap();
        let v = f.eval(&vals(&[("MKT.USSFVF1", 4.220), ("MKT.USSFVF2", 4.305)])).unwrap();
        assert!((v - 0.085).abs() < 1e-12);
        assert_eq!(f.inputs(), vec![Topic::from("MKT.USSFVF2"), Topic::from("MKT.USSFVF1")]);
    }

    #[test]
    fn precedence_parentheses_and_unary_minus() {
        let v = |s: &str| Formula::parse(s).unwrap().eval(&vals(&[("A", 2.0)])).unwrap();
        assert_eq!(v("1 + 2 * 3"), 7.0);
        assert_eq!(v("(1 + 2) * 3"), 9.0);
        assert_eq!(v("-{{A}} * 2"), -4.0);
        assert_eq!(v("10 / 4 - 0.5"), 2.0);
        assert_eq!(v("--3"), 3.0);
        assert_eq!(v("8 - 2 - 1"), 5.0); // left associative
    }

    #[test]
    fn missing_input_means_skip() {
        let f = Formula::parse("{{A}} + {{B}}").unwrap();
        assert_eq!(f.eval(&vals(&[("A", 1.0)])), None);
    }

    #[test]
    fn divide_by_zero_means_skip() {
        let f = Formula::parse("{{A}} / {{B}}").unwrap();
        assert_eq!(f.eval(&vals(&[("A", 1.0), ("B", 0.0)])), None);
    }

    #[test]
    fn parse_errors_carry_a_position() {
        for bad in ["", "1 +", "{{A}", "{{ }}", "(1 + 2", "1 2", "1 $ 2", "1..2"] {
            assert!(Formula::parse(bad).is_err(), "{bad:?} should fail");
        }
        assert_eq!(Formula::parse("1 $ 2").unwrap_err().pos, 2);
    }
}
