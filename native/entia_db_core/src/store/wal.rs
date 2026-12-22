//! Un frame per commit fisico (anche group commit). Le immagini finali sono
//! le stesse coppie chiave/valore di redb. Il replay non esegue azioni EAL.
use super::*;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

// I lettori precedenti devono rifiutare un file che richiede il WAL.
pub(super) const FORMAT: u64 = 3;
const MAGIC: &[u8; 8] = b"ENTIAW01";
const HEADER: u64 = 24;
const FRAME: usize = 24;
const BLOCK: u64 = 256 * 1024;
const END: &[u8; 4] = b"WEND";

#[derive(serde::Serialize, serde::Deserialize)]
struct Batch {
    revision: u64,
    reserved: Option<u64>,
    objects: Vec<Row>,
    catalog: Vec<Row>,
}

struct Writer {
    file: File,
    sequence: u64,
    capacity: u64,
}

pub(super) struct Log {
    writer: Mutex<Writer>,
    threshold: u64,
    bytes: AtomicU64,
    checkpoints: AtomicU64,
}

fn checksum(bytes: &[u8]) -> u32 {
    let mut crc = flate2::Crc::new();
    crc.update(bytes);
    crc.sum()
}

impl Log {
    pub fn open(path: &Path, txn: &redb::WriteTransaction, active: bool, threshold: u64) -> Result<Self> {
        // Due copie ripristinate conservano db_id, ma hanno giornali distinti.
        let mut meta = txn.open_table(META).map_err(storage_err)?;
        let saved = meta
            .get("wal_id")
            .map_err(storage_err)?
            .map(|v| <[u8; 16]>::try_from(v.value()).map_err(|_| corrupt("wal_id")))
            .transpose()?;
        let id = match saved {
            Some(id) => id,
            None if active => return Err(corrupt("missing wal_id")),
            None => {
                let id = random_u128().to_le_bytes();
                meta.insert("wal_id", id.as_slice()).map_err(storage_err)?;
                id
            }
        };
        let mut name = path.as_os_str().to_owned();
        name.push(".wal");
        let path = Path::new(&name);
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        let mut file = options
            .create(!active)
            .open(path)
            .map_err(|e| storage_err(format!("WAL {}: {e}", path.display())))?;
        let size = file.metadata().map_err(storage_err)?.len();
        let mut header = [0; HEADER as usize];
        header[..8].copy_from_slice(MAGIC);
        header[8..].copy_from_slice(&id);
        if !active && size == 0 {
            file.write_all(&header)
                .and_then(|_| file.sync_all())
                .map_err(storage_err)?;
            #[cfg(unix)]
            {
                let parent = path
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                File::open(parent).and_then(|d| d.sync_all()).map_err(storage_err)?;
            }
        } else {
            let mut found = [0; HEADER as usize];
            file.read_exact(&mut found).map_err(storage_err)?;
            if found != header || (!active && size != HEADER) {
                return Err(corrupt("foreign or unexpected WAL"));
            }
        }
        Ok(Self {
            writer: Mutex::new(Writer {
                file,
                sequence: 0,
                capacity: 0,
            }),
            threshold,
            bytes: AtomicU64::new(size.saturating_sub(HEADER)),
            checkpoints: AtomicU64::new(0),
        })
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, Writer>> {
        self.writer.lock().map_err(|_| uncertain("WAL writer failed"))
    }

    pub fn stats(&self) -> (u64, u64) {
        (
            self.bytes.load(Ordering::Acquire),
            self.checkpoints.load(Ordering::Relaxed),
        )
    }

    pub fn due(&self) -> bool {
        self.bytes.load(Ordering::Acquire) >= self.threshold
    }

    pub fn append(
        &self,
        db: &Database,
        revision: u64,
        reserved: Option<u64>,
        objects: impl Iterator<Item = Result<Row>>,
        catalog: impl Iterator<Item = Result<Row>>,
    ) -> Result<()> {
        let batch = Batch {
            revision,
            reserved,
            objects: objects.collect::<Result<_>>()?,
            catalog: catalog.collect::<Result<_>>()?,
        };
        // Limiti delle chiavi e dei valori di redb 5, prima di confermare il frame.
        for (key, value) in batch.objects.iter().chain(&batch.catalog) {
            let n = value.as_ref().map_or(0, Vec::len);
            if key.len().max(n) > 3 << 30 || key.len().saturating_add(n) > 3840 << 20 {
                return Err(storage_err("row too large for redb"));
            }
        }
        let mut frame = postcard::to_extend(&batch, vec![0u8; FRAME]).map_err(storage_err)?;
        let len = (frame.len() - FRAME) as u64;
        let crc = checksum(&frame[FRAME..]);
        let mut writer = self.lock()?;
        // Limite anche per l'uso diretto del core Rust, senza il worker OTP.
        if self.bytes.load(Ordering::Acquire) >= self.threshold.saturating_mul(2) {
            self.checkpoint_locked(db, &mut writer)?;
        }
        let seq = writer
            .sequence
            .checked_add(1)
            .ok_or_else(|| storage_err("WAL sequence exhausted"))?;
        frame[..8].copy_from_slice(&seq.to_le_bytes());
        frame[8..16].copy_from_slice(&len.to_le_bytes());
        frame[16..20].copy_from_slice(&crc.to_le_bytes());
        let header_crc = checksum(&frame[..20]);
        frame[20..24].copy_from_slice(&header_crc.to_le_bytes());
        frame.extend_from_slice(END);
        // Append all'offset logico. Riservare lo spazio a blocchi evita di
        // sincronizzare la dimensione dell'inode a ogni piccolo commit.
        let offset = self.bytes.load(Ordering::Acquire);
        let end = offset + frame.len() as u64;
        let logical_size = frame.len() as u64;
        if end > writer.capacity {
            // Inizializza anche le pagine del blocco. Un file sparso costringe
            // il filesystem ad allocarle durante i singoli sync successivi.
            let capacity = end.next_multiple_of(BLOCK.min(self.threshold));
            let padding = (capacity - end) as usize;
            frame.try_reserve_exact(padding).map_err(storage_err)?;
            frame.resize(frame.len() + padding, 0);
            writer.capacity = capacity;
        }
        writer.file.seek(SeekFrom::Start(HEADER + offset)).map_err(uncertain)?;
        writer
            .file
            .write_all(&frame)
            .and_then(|_| writer.file.sync_data())
            .map_err(uncertain)?;
        writer.sequence = seq;
        self.bytes.fetch_add(logical_size, Ordering::Release);
        Ok(())
    }

    pub fn recover(&self, txn: &redb::WriteTransaction, loaded: &mut Loaded) -> Result<()> {
        let mut writer = self.lock()?;
        writer.sequence = replay(txn, &mut writer.file, Some(loaded))?;
        let format = if self.threshold == 0 { FORMAT_VERSION } else { FORMAT };
        txn.open_table(META)
            .map_err(storage_err)?
            .insert("format", format.to_le_bytes().as_slice())
            .map_err(storage_err)?;
        Ok(())
    }

    pub fn checkpoint(&self, db: &Database) -> Result<()> {
        let mut writer = self.lock()?;
        self.checkpoint_locked(db, &mut writer)
    }

    fn checkpoint_locked(&self, db: &Database, writer: &mut Writer) -> Result<()> {
        if self.bytes.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        let txn = db.begin_write().map_err(storage_err)?;
        let seq = replay(&txn, &mut writer.file, None)?;
        if seq != writer.sequence {
            return Err(uncertain("missing WAL frames"));
        }
        txn.commit().map_err(uncertain)?;
        self.truncate(&writer.file)?;
        writer.capacity = 0;
        self.checkpoints.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn reset(&self) -> Result<()> {
        if self.bytes.load(Ordering::Acquire) != 0 {
            self.truncate(&self.lock()?.file)?;
        }
        Ok(())
    }

    fn truncate(&self, file: &File) -> Result<()> {
        // Solo dopo il commit redb. Un arresto prima di questo punto lascia
        // frame già applicati, riconoscibili dal cursore nella stessa transazione.
        file.set_len(HEADER).and_then(|_| file.sync_all()).map_err(uncertain)?;
        self.bytes.store(0, Ordering::Release);
        Ok(())
    }
}

/// Esito della lettura di un frame. Un errore di I/O non è un frame alterato.
enum Frame {
    End,
    Valid(u64),
    Bad(&'static str),
}

fn replay(txn: &redb::WriteTransaction, file: &mut File, mut recover: Option<&mut Loaded>) -> Result<u64> {
    let mut seq = txn
        .open_table(META)
        .map_err(storage_err)?
        .get("wal_seq")
        .map_err(storage_err)?
        .map(|v| read_u64(v.value()).ok_or_else(|| corrupt("wal_seq")))
        .transpose()?
        .unwrap_or(0);
    let mut remaining = file
        .metadata()
        .map_err(storage_err)?
        .len()
        .checked_sub(HEADER)
        .ok_or_else(|| corrupt("WAL header"))?;
    let mut start = file.seek(SeekFrom::Start(HEADER)).map_err(storage_err)?;
    let mut body = Vec::new();
    let mut previous = None;
    loop {
        let current = match next_frame(file, remaining, &mut body)? {
            Frame::End => break,
            Frame::Valid(current) => current,
            Frame::Bad(what) => {
                let Some(loaded) = &mut recover else {
                    return Err(corrupt(what));
                };
                // Un solo frame alla volta attende il sync, e le sue pagine
                // possono raggiungere il disco in qualsiasi ordine. Se dopo
                // non c'è un altro frame, il commit non era confermato.
                loaded.wal_discarded = torn_tail(file, start, previous.unwrap_or(0))?.ok_or_else(|| corrupt(what))?;
                break;
            }
        };
        if current == 0 || current > seq.saturating_add(1) || previous.is_some_and(|p| p != current - 1) {
            return Err(corrupt("WAL sequence"));
        }
        previous = Some(current);
        let size = (FRAME + body.len() + END.len()) as u64;
        remaining -= size;
        start += size;
        if current <= seq {
            continue;
        }
        let batch: Batch = decode(&body, "WAL frame")?;
        apply(
            txn,
            batch.revision,
            batch.reserved,
            batch.objects.into_iter().map(Ok),
            batch.catalog.into_iter().map(Ok),
        )?;
        if let Some(loaded) = &mut recover {
            loaded.revision = batch.revision;
            if let Some(r) = batch.reserved {
                loaded.reserved = r;
            }
        }
        seq = current;
    }
    txn.open_table(META)
        .map_err(storage_err)?
        .insert("wal_seq", seq.to_le_bytes().as_slice())
        .map_err(storage_err)?;
    Ok(seq)
}

/// Sequenza e lunghezza di un'intestazione integra.
fn header(head: &[u8]) -> Option<(u64, u64)> {
    (checksum(&head[..20]).to_le_bytes() == head[20..FRAME])
        .then(|| (read_u64(&head[..8]).unwrap(), read_u64(&head[8..16]).unwrap()))
}

fn next_frame(file: &mut File, remaining: u64, body: &mut Vec<u8>) -> Result<Frame> {
    if remaining < FRAME as u64 {
        return if zero_tail(file)? {
            Ok(Frame::End)
        } else {
            Ok(Frame::Bad("WAL gap"))
        };
    }
    let mut head = [0; FRAME];
    file.read_exact(&mut head).map_err(storage_err)?;
    if head == [0; FRAME] {
        // Un buco interno non può nascondere frame successivi.
        return if zero_tail(file)? {
            Ok(Frame::End)
        } else {
            Ok(Frame::Bad("WAL gap"))
        };
    }
    let Some((current, len)) = header(&head) else {
        return Ok(Frame::Bad("WAL header checksum"));
    };
    if len.saturating_add(END.len() as u64) > remaining - FRAME as u64 {
        return Ok(Frame::Bad("short WAL frame"));
    }
    body.clear();
    let size = usize::try_from(len).map_err(storage_err)?;
    body.try_reserve(size).map_err(storage_err)?;
    body.resize(size, 0);
    file.read_exact(body).map_err(storage_err)?;
    let mut end = [0; 4];
    file.read_exact(&mut end).map_err(storage_err)?;
    if end != *END {
        return Ok(Frame::Bad("WAL end marker"));
    }
    if checksum(body).to_le_bytes() != head[16..20] {
        return Ok(Frame::Bad("WAL checksum"));
    }
    Ok(Frame::Valid(current))
}

/// Byte non nulli da `start`, oppure `None` se più avanti c'è l'intestazione
/// di un frame successivo: in quel caso il frame alterato era confermato.
fn torn_tail(file: &mut File, start: u64, previous: u64) -> Result<Option<u64>> {
    file.seek(SeekFrom::Start(start)).map_err(storage_err)?;
    let mut tail = Vec::new();
    file.read_to_end(&mut tail).map_err(storage_err)?;
    let later = tail
        .windows(FRAME)
        .skip(1)
        .any(|w| w[..8] != [0; 8] && header(w).is_some_and(|(seq, _)| seq > previous));
    let used = tail.iter().rposition(|b| *b != 0).map_or(0, |i| i as u64 + 1);
    Ok((!later).then_some(used))
}

fn zero_tail(file: &mut File) -> Result<bool> {
    let mut buf = [0; 8192];
    loop {
        let n = file.read(&mut buf).map_err(storage_err)?;
        if n == 0 {
            return Ok(true);
        }
        if buf[..n].iter().any(|b| *b != 0) {
            return Ok(false);
        }
    }
}
