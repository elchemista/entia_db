//! ETF delle sole proiezioni. Il buffer è esposto in sola lettura tramite
//! una risorsa NIF. Nessuna mappa intermedia sulla BEAM.
use crate::{Fields, Value};

pub fn encode(fields: &Fields, projection: Option<&[String]>) -> Vec<u8> {
    fn binary(out: &mut Vec<u8>, s: &[u8]) {
        out.push(109);
        out.extend_from_slice(&(s.len() as u32).to_be_bytes());
        out.extend_from_slice(s);
    }
    let mut out = vec![131, 116, 0, 0, 0, 0];
    let mut count = 0u32;
    let mut pair = |k: &str, v: &Value| {
        count += 1;
        binary(&mut out, k.as_bytes());
        match v {
            Value::Null => out.extend_from_slice(b"w\x03nil"),
            Value::Bool(true) => out.extend_from_slice(b"w\x04true"),
            Value::Bool(false) => out.extend_from_slice(b"w\x05false"),
            Value::Int(i) if i32::try_from(*i).is_ok() => {
                out.push(98);
                out.extend_from_slice(&(*i as i32).to_be_bytes());
            }
            Value::Int(i) => {
                out.extend_from_slice(&[110, 8, u8::from(*i < 0)]);
                out.extend_from_slice(&i.unsigned_abs().to_le_bytes());
            }
            Value::Float(f) => {
                out.push(70);
                out.extend_from_slice(&f.to_be_bytes());
            }
            Value::Str(s) => binary(&mut out, s.as_bytes()),
            Value::Bytes(b) => binary(&mut out, b),
        }
    };
    if let Some(keys) = projection {
        for k in keys {
            if let Some(v) = fields.get(k) {
                pair(k, v);
            }
        }
    } else {
        for (k, v) in fields {
            pair(k, v);
        }
    }
    out[2..6].copy_from_slice(&count.to_be_bytes());
    compress(out)
}

/// Sotto questa dimensione la compressione non conviene.
pub const COMPRESS_MIN_BYTES: usize = 512;

/// Comprime un ETF nel formato `term_to_binary(term, [:compressed])`:
/// `131, 80, dimensione non compressa (u32 BE), stream zlib del termine`.
/// `binary_to_term/1` lo decodifica in modo trasparente. Il buffer resta
/// trattenuto dalla risorsa NIF finché la BEAM usa il binary: comprimerlo
/// riduce sia la memoria trattenuta sia i byte in coda ai sottoscrittori.
/// Se il risultato non è più piccolo si mantiene la forma non compressa.
pub fn compress(etf: Vec<u8>) -> Vec<u8> {
    if etf.len() < COMPRESS_MIN_BYTES || etf.len() - 1 > u32::MAX as usize {
        return etf;
    }
    let packed = miniz_oxide::deflate::compress_to_vec_zlib(&etf[1..], 6);
    if packed.len() + 6 >= etf.len() {
        return etf;
    }
    let mut out = Vec::with_capacity(packed.len() + 6);
    out.push(131);
    out.push(80);
    out.extend_from_slice(&((etf.len() - 1) as u32).to_be_bytes());
    out.extend_from_slice(&packed);
    out
}
