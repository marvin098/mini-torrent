//! Minimalny parser formatu bencode (używanego w plikach .torrent i odpowiedziach trackerów).

use anyhow::{anyhow, bail, Result};
use std::collections::BTreeMap;

#[derive(Debug, Clone)]
pub enum Value {
    Int(i64),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Dict(BTreeMap<Vec<u8>, Value>),
}

impl Value {
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Dict(d) => d.get(key.as_bytes()),
            _ => None,
        }
    }
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(b) => Some(b),
            _ => None,
        }
    }
    pub fn as_str(&self) -> Option<String> {
        self.as_bytes().map(|b| String::from_utf8_lossy(b).into_owned())
    }
    pub fn as_list(&self) -> Option<&[Value]> {
        match self {
            Value::List(l) => Some(l),
            _ => None,
        }
    }
}

pub fn decode(data: &[u8]) -> Result<Value> {
    Parser { data, pos: 0 }.parse()
}

/// Zwraca surowe bajty wartości pod kluczem `key` w słowniku najwyższego poziomu.
/// Potrzebne do policzenia info_hash dokładnie z oryginalnych bajtów sekcji "info".
pub fn raw_value_of<'a>(data: &'a [u8], key: &str) -> Result<Option<&'a [u8]>> {
    let mut p = Parser { data, pos: 0 };
    if p.peek()? != b'd' {
        bail!("plik nie zaczyna się od słownika bencode");
    }
    p.pos += 1;
    while p.peek()? != b'e' {
        let k = p.parse_bytes()?;
        let start = p.pos;
        p.parse()?;
        if k == key.as_bytes() {
            return Ok(Some(&data[start..p.pos]));
        }
    }
    Ok(None)
}

struct Parser<'a> {
    data: &'a [u8],
    pos: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Result<u8> {
        self.data
            .get(self.pos)
            .copied()
            .ok_or_else(|| anyhow!("nieoczekiwany koniec danych bencode"))
    }

    fn find(&self, b: u8) -> Result<usize> {
        self.data[self.pos..]
            .iter()
            .position(|&c| c == b)
            .map(|i| self.pos + i)
            .ok_or_else(|| anyhow!("brak terminatora '{}'", b as char))
    }

    fn parse(&mut self) -> Result<Value> {
        match self.peek()? {
            b'i' => {
                self.pos += 1;
                let end = self.find(b'e')?;
                let n = std::str::from_utf8(&self.data[self.pos..end])?.parse()?;
                self.pos = end + 1;
                Ok(Value::Int(n))
            }
            b'l' => {
                self.pos += 1;
                let mut items = Vec::new();
                while self.peek()? != b'e' {
                    items.push(self.parse()?);
                }
                self.pos += 1;
                Ok(Value::List(items))
            }
            b'd' => {
                self.pos += 1;
                let mut map = BTreeMap::new();
                while self.peek()? != b'e' {
                    let k = self.parse_bytes()?;
                    let v = self.parse()?;
                    map.insert(k, v);
                }
                self.pos += 1;
                Ok(Value::Dict(map))
            }
            b'0'..=b'9' => Ok(Value::Bytes(self.parse_bytes()?)),
            c => bail!("niepoprawny bajt bencode {c:#04x} na pozycji {}", self.pos),
        }
    }

    fn parse_bytes(&mut self) -> Result<Vec<u8>> {
        let colon = self.find(b':')?;
        let len: usize = std::str::from_utf8(&self.data[self.pos..colon])?.parse()?;
        let start = colon + 1;
        let end = start
            .checked_add(len)
            .filter(|&e| e <= self.data.len())
            .ok_or_else(|| anyhow!("napis bencode wychodzi poza dane"))?;
        self.pos = end;
        Ok(self.data[start..end].to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_nested() {
        let v = decode(b"d3:fooi42e4:listl1:a1:bee").unwrap();
        assert_eq!(v.get("foo").unwrap().as_int(), Some(42));
        assert_eq!(v.get("list").unwrap().as_list().unwrap().len(), 2);
    }

    #[test]
    fn raw_span() {
        let data = b"d8:announce3:url4:infod4:name1:xee";
        assert_eq!(raw_value_of(data, "info").unwrap().unwrap(), b"d4:name1:xe");
    }
}
