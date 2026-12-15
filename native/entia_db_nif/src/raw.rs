//! Buffer dei campi opachi, condivisi fra la BEAM e le versioni del core.
use super::{arg_error, core, Encoder, Env, Mutex, Res, Resource, ResourceArc, Term};

// L'ambiente indipendente conserva il termine (un riferimento per i
// binary off-heap). Non viene mai svuotato o riutilizzato. Il mutex
// serializza esclusivamente gli accessi Rustler allo stesso ambiente.
struct BeamBytes(Mutex<(rustler::OwnedEnv, rustler::env::SavedTerm)>);

impl AsRef<[u8]> for BeamBytes {
    fn as_ref(&self) -> &[u8] {
        let (env, term) = &*self.0.lock().unwrap_or_else(|e| e.into_inner());
        // Il buffer è immutabile e resta valido per tutta la vita di self.
        env.run(|e| {
            term.load(e)
                .decode::<rustler::Binary>()
                .expect("saved binary")
                .as_slice()
        })
    }
}

pub(super) fn decode(term: Term) -> Res<core::Bytes> {
    let binary = term
        .decode::<rustler::Binary>()
        .map_err(|_| arg_error("expected {:bytes, binary}"))?;
    if binary.len() > core::value::limits::MAX_BYTES {
        return Err(core::Error::new(
            "limit_exceeded",
            core::Phase::Validate,
            "byte value too large",
        ));
    }
    // Per i binary piccoli sullo heap della BEAM salvare un ambiente
    // costerebbe più del buffer stesso e richiederebbe comunque una copia.
    if binary.len() <= 64 {
        return Ok(core::Bytes::new(binary.as_slice().to_vec()));
    }
    let env = rustler::OwnedEnv::new();
    let saved = env.save(term);
    Ok(core::Bytes::new(BeamBytes(Mutex::new((env, saved)))))
}

struct BytesResource(core::Bytes);
#[rustler::resource_impl]
impl Resource for BytesResource {}

pub(super) fn encode<'a>(env: Env<'a>, bytes: &core::Bytes) -> Term<'a> {
    if let Some(buffer) = bytes.storage::<BeamBytes>() {
        let (owner, term) = &*buffer.0.lock().unwrap_or_else(|e| e.into_inner());
        return owner.run(|source| term.load(source).in_env(env));
    }
    // Anche i buffer letti da disco sono condivisi con la BEAM.
    ResourceArc::new(BytesResource(bytes.clone()))
        .make_binary(env, |r| &r.0)
        .encode(env)
}

pub(super) fn try_encode<'a>(env: Env<'a>, bytes: &core::Bytes) -> Option<Term<'a>> {
    if let Some(buffer) = bytes.storage::<BeamBytes>() {
        let (owner, term) = &*buffer.0.try_lock().ok()?;
        return Some(owner.run(|source| term.load(source).in_env(env)));
    }
    Some(encode(env, bytes))
}
