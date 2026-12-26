//! Stima delle richieste trattenute dalla coda. Non serializza i valori e
//! conta anche i dati condivisi delle versioni tenute vive dalla proposta.
use super::*;
use crate::{
    subscription::{fields_bytes, value_bytes},
    Key,
};

fn key(k: &Key) -> u64 {
    match k {
        Key::Int(_) => 8,
        Key::Str(s) => s.len() as u64,
    }
}
fn id(i: &Identity) -> u64 {
    48 + i.ty.len() as u64 + key(&i.id)
}

fn params(p: &Params) -> u64 {
    p.iter()
        .map(|(name, val)| {
            64 + name.len() as u64
                + match val {
                    Param::Object(i) => id(i),
                    Param::Record(fields) => fields_bytes(fields),
                    Param::Ref(r) => id(&r.identity) + fields_bytes(r.fields()),
                    Param::Value(v) => value_bytes(v),
                }
        })
        .sum()
}

fn sched(s: &crate::ast::ScheduleDecl, p: &Params) -> u64 {
    128 + id(&s.target)
        + s.action.len() as u64
        + s.key.as_ref().map_or(0, |s| s.len() as u64)
        + s.require.as_ref().map_or(0, |s| s.len() as u64)
        + params(p)
}

fn op_bytes(op: &WriteOp) -> u64 {
    std::mem::size_of::<WriteOp>() as u64
        + match op {
            WriteOp::Append(ty, f) => ty.len() as u64 + fields_bytes(f),
            WriteOp::Put(i, f) | WriteOp::Patch(i, f) => id(i) + fields_bytes(f),
            WriteOp::Revise(i, f, removed) => {
                id(i) + fields_bytes(f) + removed.iter().map(|n| n.len() as u64 + 24).sum::<u64>()
            }
            WriteOp::Expect(i, _) | WriteOp::Delete(i) | WriteOp::Ack(i, _) => id(i),
            WriteOp::Emit(name, f) => name.len() as u64 + fields_bytes(f),
            WriteOp::Send(i, name, f, _) => id(i) + name.len() as u64 + fields_bytes(f),
            WriteOp::Schedule(s, p) => sched(s, p),
            WriteOp::Members(check) => check.approx_bytes(),
            WriteOp::CancelSchedule(k) => k.len() as u64,
        }
}

fn reads_bytes(reads: &[(Identity, Option<u64>)], groups: &[(Group, Vec<Identity>)]) -> u64 {
    reads.iter().map(|(i, _)| id(i) + 16).sum::<u64>()
        + groups
            .iter()
            .map(|(g, ids)| 64 + g.name.len() as u64 + key(&g.key) + ids.iter().map(id).sum::<u64>())
            .sum::<u64>()
}

fn pairs(values: &[(String, Value)]) -> u64 {
    values.iter().map(|(k, v)| 32 + k.len() as u64 + value_bytes(v)).sum()
}

impl PendingCommit {
    fn approx_bytes(&self) -> u64 {
        let mut bytes =
            std::mem::size_of::<Self>() as u64 + params(&self.params) + reads_bytes(&self.reads, &self.group_reads);
        for ch in &self.changes {
            bytes += id(&ch.identity) + 128;
            for r in ch.before.iter().chain(ch.after.iter()) {
                bytes += fields_bytes(&r.fields);
                for g in &r.groups {
                    bytes += 48 + g.name.len() as u64 + key(&g.key);
                }
            }
        }
        for (i, name, f, _) in &self.mail {
            bytes += id(i) + name.len() as u64 + fields_bytes(f);
        }
        for e in &self.events {
            bytes += e.name.len() as u64 + pairs(&e.fields);
        }
        for job in &self.jobs {
            bytes += 128 + (job.source.len() + job.name.len()) as u64 + params(&job.bindings);
        }
        for plan in &self.planned {
            bytes += match plan {
                crate::exec::Planned::Set(s, p) => sched(s, p),
                crate::exec::Planned::Cancel(key) => 24 + key.len() as u64,
            };
        }
        bytes += self.queries.iter().map(|q| q.approx_bytes()).sum::<u64>();
        bytes += self.deleted.iter().map(id).sum::<u64>();
        bytes
            + match &self.output {
                PendingOutput::None => 0,
                PendingOutput::Map(m) => pairs(m),
                PendingOutput::Rows(rows) | PendingOutput::Page { rows, .. } => {
                    rows.iter().map(|(k, f)| 32 + key(k) + fields_bytes(f)).sum()
                }
                PendingOutput::Value(v) => value_bytes(v),
                PendingOutput::Ref { identity, fields } => {
                    id(identity) + fields.iter().flatten().map(|s| 24 + s.len() as u64).sum::<u64>()
                }
            }
    }
}

impl Request {
    pub fn approx_bytes(&self) -> u64 {
        let (grants, size) = match self {
            Request::Write { ops, grants, .. } => (grants, ops.iter().map(op_bytes).sum::<u64>()),
            Request::Action {
                plan,
                pending,
                grants,
                expected,
            } => {
                let basis = expected.as_ref().map_or(0, |b| reads_bytes(&b.reads, &b.groups));
                (
                    grants,
                    basis + pending.approx_bytes() + std::mem::size_of_val(plan.action.stmts.as_slice()) as u64,
                )
            }
        };
        128 + size + grants.0.iter().map(|(i, t)| id(i) + t.len() as u64).sum::<u64>()
    }
}
