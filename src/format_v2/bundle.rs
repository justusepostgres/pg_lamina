//! Packed part metadata bundle (`part.bundle`).
//!
//! `finalize_part_dir` packs every small per-part metadata file (`primary.idx` and each
//! column's `.mrk`, `.mm`, `.lmrk`, `.lmm`, `.dups`, `.hgrn`, `.nemp`) into one sequential file and
//! removes the originals, so a wide part has a handful of files instead of hundreds and
//! opening it costs one `open()` plus one header read instead of hundreds of cold inode
//! lookups. Members are read lazily with `pread` (or served from memory when the whole
//! bundle is small), so queries still touch only the columns they need. Parts without a
//! bundle keep loading their individual files.
//!
//! ```text
//! magic "LPB1" | num_entries u32
//! | directory: num_entries x (kind u8 | col u32 | offset u64 | len u64)
//! | member bytes
//! ```

use std::{
    collections::HashMap,
    fs::{self, File},
    io::{BufWriter, Write},
    os::unix::fs::FileExt,
    path::Path,
    sync::Arc,
};

use crate::format_v2::{non_empty::NempSource, raw::FileStamp, writer::fsync_file};

pub(crate) const BUNDLE_FILE: &str = "part.bundle";
const MAGIC: &[u8; 4] = b"LPB1";
const FIXED: usize = 8;
const DIR_ENTRY: usize = 1 + 4 + 8 + 8;
/// Bundles up to this size are read whole at open time.
const RESIDENT_MAX: u64 = 1 << 20;
/// `col` of part-level members.
const PART_COL: u32 = u32::MAX;

/// Kinds of bundled metadata files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum MemberKind {
    PrimaryIdx = 0,
    ZoneMaps = 1,
    Marks = 2,
    LenMarks = 3,
    LenZoneMaps = 4,
    Dups = 5,
    HeavyGranules = 6,
    NonEmpty = 7,
}

impl MemberKind {
    pub(crate) const PER_COLUMN: [Self; 7] = [
        Self::Marks,
        Self::ZoneMaps,
        Self::LenMarks,
        Self::LenZoneMaps,
        Self::Dups,
        Self::HeavyGranules,
        Self::NonEmpty,
    ];

    fn from_u8(v: u8) -> Option<Self> {
        Some(match v {
            0 => Self::PrimaryIdx,
            1 => Self::ZoneMaps,
            2 => Self::Marks,
            3 => Self::LenMarks,
            4 => Self::LenZoneMaps,
            5 => Self::Dups,
            6 => Self::HeavyGranules,
            7 => Self::NonEmpty,
            _ => return None,
        })
    }

    /// The standalone file name of this member (`col` is ignored for part-level kinds).
    pub(crate) fn file_name(self, col: usize) -> String {
        match self {
            Self::PrimaryIdx => "primary.idx".to_string(),
            Self::ZoneMaps => crate::format_v2::col_mm_name(col),
            Self::Marks => crate::format_v2::col_mrk_name(col),
            Self::LenMarks => crate::format_v2::col_lmrk_name(col),
            Self::LenZoneMaps => crate::format_v2::col_lmm_name(col),
            Self::Dups => crate::format_v2::col_dups_name(col),
            Self::HeavyGranules => crate::format_v2::col_hgrn_name(col),
            Self::NonEmpty => crate::format_v2::col_nemp_name(col),
        }
    }

    fn col_key(self, col: usize) -> u32 {
        match self {
            Self::PrimaryIdx => PART_COL,
            _ => col as u32,
        }
    }
}

/// Pack the metadata files of `dir` (a part with `num_cols` columns) into
/// [`BUNDLE_FILE`], fsync it, then remove the packed originals. Returns the bundle's
/// header bytes (member bytes were already accounted for by their writers); 0 when there
/// was nothing to pack.
pub(crate) fn bundle_part_dir(dir: &Path, num_cols: usize) -> Result<u64, String> {
    let mut members: Vec<(MemberKind, u32, std::path::PathBuf)> = Vec::new();
    let mut push = |kind: MemberKind, col: usize| {
        let path = dir.join(kind.file_name(col));
        if path.exists() {
            members.push((kind, kind.col_key(col), path));
        }
    };
    push(MemberKind::PrimaryIdx, 0);
    for col in 0..num_cols {
        for kind in MemberKind::PER_COLUMN {
            push(kind, col);
        }
    }
    if members.is_empty() {
        return Ok(0);
    }
    let header_len = FIXED + members.len() * DIR_ENTRY;
    // Sizes first, for the directory; members are then streamed in, never held whole.
    let mut lens = Vec::with_capacity(members.len());
    for (_, _, path) in &members {
        let meta = fs::metadata(path).map_err(|e| format!("stat {}: {e}", path.display()))?;
        lens.push(meta.len());
    }
    let mut header = Vec::with_capacity(header_len);
    header.extend_from_slice(MAGIC);
    header.extend_from_slice(
        &u32::try_from(members.len())
            .map_err(|_| "too many bundle members")?
            .to_le_bytes(),
    );
    let mut off = header_len as u64;
    for ((kind, col, _), &len) in members.iter().zip(&lens) {
        header.push(*kind as u8);
        header.extend_from_slice(&col.to_le_bytes());
        header.extend_from_slice(&off.to_le_bytes());
        header.extend_from_slice(&len.to_le_bytes());
        off += len;
    }
    let path = dir.join(BUNDLE_FILE);
    let write_err = |e: std::io::Error| format!("write {}: {e}", path.display());
    let f = File::create(&path).map_err(|e| format!("create {}: {e}", path.display()))?;
    let mut out = BufWriter::new(f);
    out.write_all(&header).map_err(write_err)?;
    for ((_, _, p), &len) in members.iter().zip(&lens) {
        let mut src = File::open(p).map_err(|e| format!("open {}: {e}", p.display()))?;
        let copied = std::io::copy(&mut src, &mut out).map_err(write_err)?;
        if copied != len {
            return Err(format!("{} changed size while bundling", p.display()));
        }
    }
    let f = out.into_inner().map_err(|e| write_err(e.into_error()))?;
    fsync_file(&f)?;
    for (_, _, p) in &members {
        fs::remove_file(p).map_err(|e| format!("remove {}: {e}", p.display()))?;
    }
    Ok(header_len as u64)
}

/// An opened `part.bundle`: the directory is resident; members are read on demand.
pub(crate) struct PartBundle {
    file: Arc<File>,
    stamp: FileStamp,
    /// The whole file, when small enough to read at open.
    resident: Option<Arc<Vec<u8>>>,
    members: HashMap<(MemberKind, u32), (u64, u64)>,
}

impl std::fmt::Debug for PartBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartBundle")
            .field("members", &self.members.len())
            .field("resident", &self.resident.is_some())
            .finish()
    }
}

impl PartBundle {
    /// Open `dir`'s bundle, `Ok(None)` when the part has none (legacy layout).
    pub(crate) fn open(dir: &Path) -> Result<Option<Self>, String> {
        let path = dir.join(BUNDLE_FILE);
        let file = match File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(format!("open {}: {e}", path.display())),
        };
        let meta = file
            .metadata()
            .map_err(|e| format!("stat {}: {e}", path.display()))?;
        Self::from_file(file, FileStamp::from_meta(&meta), meta.len())
            .map(Some)
            .map_err(|e| format!("{e} in {}", path.display()))
    }

    fn from_file(file: File, stamp: FileStamp, file_len: u64) -> Result<Self, String> {
        const BAD: &str = "corrupt part bundle";
        let resident = if file_len <= RESIDENT_MAX {
            let mut all = vec![0u8; file_len as usize];
            file.read_exact_at(&mut all, 0)
                .map_err(|e| format!("read part bundle: {e}"))?;
            Some(Arc::new(all))
        } else {
            None
        };
        let mut fixed = [0u8; FIXED];
        match &resident {
            Some(all) => fixed.copy_from_slice(all.get(..FIXED).ok_or(BAD)?),
            None => file
                .read_exact_at(&mut fixed, 0)
                .map_err(|e| format!("read part bundle: {e}"))?,
        }
        if &fixed[..4] != MAGIC {
            return Err(BAD.into());
        }
        let n = u32::from_le_bytes(fixed[4..8].try_into().unwrap()) as usize;
        // Bound the directory by the file size before allocating it.
        let dir_len = n.checked_mul(DIR_ENTRY).ok_or(BAD)?;
        let header_len = (FIXED + dir_len) as u64;
        if header_len > file_len {
            return Err(BAD.into());
        }
        let dir_bytes: Vec<u8> = match &resident {
            Some(all) => all[FIXED..header_len as usize].to_vec(),
            None => {
                let mut d = vec![0u8; dir_len];
                file.read_exact_at(&mut d, FIXED as u64)
                    .map_err(|e| format!("read part bundle directory: {e}"))?;
                d
            }
        };
        let mut members = HashMap::with_capacity(n);
        // Members are laid out in directory order without overlap.
        let mut prev_end = header_len;
        for e in dir_bytes.as_chunks::<DIR_ENTRY>().0 {
            let col = u32::from_le_bytes(e[1..5].try_into().unwrap());
            let off = u64::from_le_bytes(e[5..13].try_into().unwrap());
            let len = u64::from_le_bytes(e[13..21].try_into().unwrap());
            let end = off
                .checked_add(len)
                .filter(|&end| off >= prev_end && end <= file_len)
                .ok_or(BAD)?;
            prev_end = end;
            // A kind this build does not know (written by a newer one) is skipped.
            let Some(kind) = MemberKind::from_u8(e[0]) else {
                continue;
            };
            if members.insert((kind, col), (off, len)).is_some() {
                return Err(BAD.into());
            }
        }
        Ok(Self {
            file: Arc::new(file),
            stamp,
            resident,
            members,
        })
    }

    /// Location of member `kind` of column `col` for lazy ranged reads, `None` when the
    /// bundle has no such member.
    pub(crate) fn source(&self, kind: MemberKind, col: usize) -> Option<NempSource> {
        let &(offset, len) = self.members.get(&(kind, kind.col_key(col)))?;
        Some(NempSource {
            file: self.file.clone(),
            resident: self.resident.clone(),
            stamp: self.stamp,
            offset,
            len,
        })
    }

    /// Bytes of member `kind` of column `col`, `None` when the bundle has no such member.
    pub(crate) fn read(&self, kind: MemberKind, col: usize) -> Result<Option<Vec<u8>>, String> {
        let Some(&(off, len)) = self.members.get(&(kind, kind.col_key(col))) else {
            return Ok(None);
        };
        Ok(Some(match &self.resident {
            Some(all) => all[off as usize..(off + len) as usize].to_vec(),
            None => {
                let mut buf = vec![0u8; len as usize];
                self.file
                    .read_exact_at(&mut buf, off)
                    .map_err(|e| format!("pread part bundle at {off}: {e}"))?;
                buf
            }
        }))
    }

    #[cfg(test)]
    pub(crate) fn num_members(&self) -> usize {
        self.members.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!(
            "lamina_bundle_{name}_{}_{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = fs::remove_dir_all(&d);
        fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn bundle_roundtrip_removes_originals() {
        let d = tmp_dir("rt");
        fs::write(d.join("primary.idx"), b"pk").unwrap();
        fs::write(d.join("col_0.mrk"), b"m0").unwrap();
        fs::write(d.join("col_0.mm"), b"z0").unwrap();
        fs::write(d.join("col_1.mm"), b"").unwrap();
        fs::write(d.join("col_1.lmm"), vec![7u8; 48]).unwrap();
        fs::write(d.join("col_1.bin"), b"data").unwrap();
        let hdr = bundle_part_dir(&d, 2).unwrap();
        assert_eq!(hdr, (FIXED + 5 * DIR_ENTRY) as u64);
        for f in [
            "primary.idx",
            "col_0.mrk",
            "col_0.mm",
            "col_1.mm",
            "col_1.lmm",
        ] {
            assert!(!d.join(f).exists(), "{f} should be packed");
        }
        assert!(d.join("col_1.bin").exists());
        let b = PartBundle::open(&d).unwrap().unwrap();
        assert_eq!(b.num_members(), 5);
        assert_eq!(b.read(MemberKind::PrimaryIdx, 9).unwrap().unwrap(), b"pk");
        assert_eq!(b.read(MemberKind::Marks, 0).unwrap().unwrap(), b"m0");
        assert_eq!(b.read(MemberKind::ZoneMaps, 1).unwrap().unwrap(), b"");
        assert_eq!(
            b.read(MemberKind::LenZoneMaps, 1).unwrap().unwrap(),
            vec![7u8; 48]
        );
        assert!(b.read(MemberKind::Marks, 1).unwrap().is_none());
        // Non-resident path (large bundle) serves the same bytes.
        let meta = fs::metadata(d.join(BUNDLE_FILE)).unwrap();
        let f = File::open(d.join(BUNDLE_FILE)).unwrap();
        let mut nb = PartBundle::from_file(f, FileStamp::from_meta(&meta), meta.len()).unwrap();
        nb.resident = None;
        assert_eq!(nb.read(MemberKind::Marks, 0).unwrap().unwrap(), b"m0");
        // No bundle: legacy layout.
        assert!(PartBundle::open(&tmp_dir("none")).unwrap().is_none());
        // Nothing to pack: no bundle written.
        let e = tmp_dir("empty");
        assert_eq!(bundle_part_dir(&e, 3).unwrap(), 0);
        assert!(!e.join(BUNDLE_FILE).exists());
    }

    #[test]
    fn corrupt_bundles_are_rejected() {
        let d = tmp_dir("bad");
        fs::write(d.join("col_0.mrk"), b"m0").unwrap();
        bundle_part_dir(&d, 1).unwrap();
        let good = fs::read(d.join(BUNDLE_FILE)).unwrap();
        let check = |img: &[u8]| {
            fs::write(d.join(BUNDLE_FILE), img).unwrap();
            PartBundle::open(&d)
        };
        assert!(check(&good).is_ok());
        assert!(check(&good[..good.len() - 1]).is_err());
        let mut bad = good.clone();
        bad[0] = b'X';
        assert!(check(&bad).is_err());
        let mut bad = good.clone();
        bad[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(check(&bad).is_err());
        let mut bad = good.clone();
        bad[FIXED + 5..FIXED + 13].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(check(&bad).is_err());
    }

    /// Directory entry `i` of `img`: `(kind, offset, len)` positions.
    fn entry(i: usize) -> (usize, usize, usize) {
        let at = FIXED + i * DIR_ENTRY;
        (at, at + 5, at + 13)
    }

    #[test]
    fn unknown_member_kinds_are_skipped() {
        let d = tmp_dir("unk");
        fs::write(d.join("col_0.mrk"), b"m0").unwrap();
        fs::write(d.join("col_0.mm"), b"z0").unwrap();
        bundle_part_dir(&d, 1).unwrap();
        let good = fs::read(d.join(BUNDLE_FILE)).unwrap();
        // Entry 1 (`col_0.mm`) becomes an unknown kind: the rest still opens.
        let mut img = good.clone();
        img[entry(1).0] = 99;
        fs::write(d.join(BUNDLE_FILE), &img).unwrap();
        let b = PartBundle::open(&d).unwrap().unwrap();
        assert_eq!(b.num_members(), 1);
        assert_eq!(b.read(MemberKind::Marks, 0).unwrap().unwrap(), b"m0");
        assert!(b.read(MemberKind::ZoneMaps, 0).unwrap().is_none());
        // Its range is still checked.
        let (_, off, _) = entry(1);
        img[off..off + 8].copy_from_slice(&(good.len() as u64).to_le_bytes());
        fs::write(d.join(BUNDLE_FILE), &img).unwrap();
        assert!(PartBundle::open(&d).is_err());
    }

    #[test]
    fn overlapping_members_are_rejected() {
        let d = tmp_dir("ovl");
        fs::write(d.join("col_0.mrk"), b"m0m0").unwrap();
        fs::write(d.join("col_0.mm"), b"z0z0").unwrap();
        bundle_part_dir(&d, 1).unwrap();
        let good = fs::read(d.join(BUNDLE_FILE)).unwrap();
        let check = |img: &[u8]| {
            fs::write(d.join(BUNDLE_FILE), img).unwrap();
            PartBundle::open(&d)
        };
        assert!(check(&good).is_ok());
        let rd = |img: &[u8], at: usize| u64::from_le_bytes(img[at..at + 8].try_into().unwrap());
        let (_, off1, _) = entry(1);
        // The second member starting inside the first.
        let mut bad = good.clone();
        let o = rd(&bad, off1) - 1;
        bad[off1..off1 + 8].copy_from_slice(&o.to_le_bytes());
        assert!(check(&bad).is_err());
        // Both members on the same bytes.
        let mut bad = good.clone();
        let (_, off0, _) = entry(0);
        let o = rd(&bad, off0);
        bad[off1..off1 + 8].copy_from_slice(&o.to_le_bytes());
        assert!(check(&bad).is_err());
        // The first member's length running into the second.
        let mut bad = good.clone();
        let (_, _, len0) = entry(0);
        bad[len0..len0 + 8].copy_from_slice(&5u64.to_le_bytes());
        assert!(check(&bad).is_err());
    }
}
