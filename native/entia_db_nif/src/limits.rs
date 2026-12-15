use super::*;

#[derive(Clone, Copy)]
pub(super) struct Commit {
    pub max_batch_size: usize,
    pub max_batch_bytes: u64,
    pub max_queue_size: usize,
    pub max_queue_bytes: u64,
}
impl Default for Commit {
    fn default() -> Self {
        Self {
            max_batch_size: 128,
            max_batch_bytes: 8 << 20,
            max_queue_size: 8192,
            max_queue_bytes: 64 << 20,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Delivery {
    pub workers: usize,
    pub max_queue_bytes: u64,
    pub max_lane_batch: usize,
    pub max_lane_bytes: u64,
}
impl Default for Delivery {
    fn default() -> Self {
        Self {
            workers: 4,
            max_queue_bytes: 64 << 20,
            max_lane_batch: 256,
            max_lane_bytes: 4 << 20,
        }
    }
}

fn positive(key: &str, term: Term) -> Res<u64> {
    term.decode::<u64>()
        .ok()
        .filter(|n| *n > 0 && *n <= usize::MAX as u64)
        .ok_or_else(|| arg_error(format!("{key} must be a positive integer")))
}

impl Commit {
    pub fn parse(term: Term) -> Res<Self> {
        let mut c = Self::default();
        for (k, v) in decode_opts(term)? {
            let n = positive(&k, v)?;
            match k.as_str() {
                "max_batch_size" => c.max_batch_size = n as usize,
                "max_batch_bytes" => c.max_batch_bytes = n,
                "max_queue_size" => c.max_queue_size = n as usize,
                "max_queue_bytes" => c.max_queue_bytes = n,
                _ => return Err(arg_error(format!("unknown commit option {k}"))),
            }
        }
        Ok(c)
    }
}
impl Delivery {
    pub fn parse(term: Term) -> Res<Self> {
        let mut d = Self::default();
        for (k, v) in decode_opts(term)? {
            let n = positive(&k, v)?;
            match k.as_str() {
                "workers" if n <= 64 => d.workers = n as usize,
                "workers" => return Err(arg_error("delivery workers must be in 1..64")),
                "max_queue_bytes" => d.max_queue_bytes = n,
                "max_lane_batch" => d.max_lane_batch = n as usize,
                "max_lane_bytes" => d.max_lane_bytes = n,
                _ => return Err(arg_error(format!("unknown delivery option {k}"))),
            }
        }
        Ok(d)
    }
}
