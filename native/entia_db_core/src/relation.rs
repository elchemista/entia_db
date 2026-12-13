//! Un arco è una coppia di appartenenze riservate, una per estremo.
//! L'indice dei gruppi risponde in entrambe le direzioni.
use crate::{Group, Identity};

pub fn edge(anchor: &Identity, kind: &str, incoming: bool) -> Group {
    let dir = if incoming { "in" } else { "out" };
    Group::new(format!("\0{dir}\0{kind}\0{}", anchor.ty), anchor.id.clone())
}

pub fn reverse(group: &Group, owner: &Identity) -> Option<(Identity, Group)> {
    let (dir, rest) = group.name.strip_prefix('\0')?.split_once('\0')?;
    let (kind, ty) = rest.split_once('\0')?;
    match dir {
        "in" | "out" => Some((Identity::new(ty, group.key.clone()), edge(owner, kind, dir == "out"))),
        _ => None,
    }
}
