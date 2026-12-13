//! `ObjectRef`: vista immutabile di un oggetto a una revisione.

use std::sync::Arc;

use crate::error::{Error, Phase, Result};
use crate::value::{Fields, Identity, Record, Value};

/// Snapshot immutabile della proiezione di un oggetto.
///
/// Contiene l'istanza che lo ha prodotto, l'identità, la revisione della vista
/// e la versione dell'oggetto. I dati non dipendono da lock o transazioni:
/// restano leggibili anche dopo la chiusura del database.
#[derive(Debug, Clone, PartialEq)]
pub struct ObjectSnapshot {
    pub instance: u64,
    pub identity: Identity,
    pub revision: u64,
    pub version: u64,
    fields: Arc<Fields>,
    projection: Option<Arc<[String]>>,
}

impl ObjectSnapshot {
    /// Crea lo snapshot. Con una proiezione copia solo i campi richiesti, così
    /// un campo piccolo non mantiene vivo l'intero oggetto.
    pub fn new(
        instance: u64,
        identity: Identity,
        revision: u64,
        record: &Record,
        projection: Option<&[String]>,
    ) -> ObjectSnapshot {
        let (fields, projection) = match projection {
            None => (Arc::clone(&record.fields), None),
            Some(names) => (
                Arc::new(project(&record.fields, Some(names))),
                Some(Arc::from(names.to_vec())),
            ),
        };
        ObjectSnapshot {
            instance,
            identity,
            revision,
            version: record.version,
            fields,
            projection,
        }
    }

    /// Legge un campo. `Ok(None)` indica un campo assente nello stato,
    /// distinto da un campo escluso dalla proiezione.
    pub fn fetch(&self, field: &str) -> Result<Option<&Value>> {
        if let Some(names) = &self.projection {
            if !names.iter().any(|n| n == field) {
                return Err(Error::new(
                    "field_not_projected",
                    Phase::Reference,
                    format!("field `{field}` is not part of this reference's projection"),
                ));
            }
        }
        Ok(self.fields.get(field))
    }

    /// Tutti i campi inclusi nello snapshot.
    pub fn fields(&self) -> &Fields {
        &self.fields
    }

    pub fn projection(&self) -> Option<&[String]> {
        self.projection.as_deref()
    }
}

/// Copia i campi indicati (tutti se `names` è `None`).
pub fn project(fields: &Fields, names: Option<&[String]>) -> Fields {
    match names {
        None => fields.clone(),
        Some(names) => names
            .iter()
            .filter_map(|n| fields.get(n).map(|v| (n.clone(), v.clone())))
            .collect(),
    }
}
