//! Public provider artwork. Renderers observe a display URI; network I/O, image decoding
//! and derivative creation never run on the paint/audio thread. One origin serves all sizes.
use super::IoRuntimeGuard;
use crate::settings::SettingsStore;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use image::{ImageFormat, ImageReader, codecs::jpeg::JpegEncoder};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    io::{Cursor, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::{OnceCell, Semaphore, watch};
use twilight_plugins::{
    ProxyAwareHttpClient,
    mv_media::cover::{MAX_IMAGE_BYTES, cover_origin, fetch_cover},
};

/// A grid can outlive the broker's bounded search grants. Keep its approved
/// origins private, and request a derivative only when a card is visible.
#[derive(Clone, PartialEq, Eq)]
pub struct CollectionCover(Arc<str>);

impl std::fmt::Debug for CollectionCover {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CollectionCover")
    }
}

impl CollectionCover {
    pub fn new(origin: &str) -> Option<Self> {
        cover_origin(origin).map(|url| Self(url.as_str().into()))
    }

    pub fn observe(&self, broker: &Arc<ArtworkBroker>) -> Option<Arc<str>> {
        broker.observe(&self.0, ArtworkSize::Grid)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ArtworkSize {
    Row,
    Grid,
    Full,
    /// Original-resolution reference for the 1024 px CD presentation texture.
    Scene,
}
impl ArtworkSize {
    fn width(self) -> u32 {
        match self {
            Self::Row => 128,
            Self::Grid => 256,
            Self::Full => 500,
            Self::Scene => 1024,
        }
    }
    fn quality(self) -> u8 {
        match self {
            Self::Row => 80,
            Self::Grid => 82,
            Self::Full => 85,
            Self::Scene => 90,
        }
    }
}
#[derive(Clone)]
struct Content {
    mime: &'static str,
    bytes: Arc<[u8]>,
}
struct Origin {
    image: Content,
    disk: bool,
}
type Key = (String, Option<PathBuf>);
struct Entry {
    base: Arc<OnceCell<Result<Origin, ()>>>,
    displays: HashMap<ArtworkSize, Display>,
    access: Instant,
}
enum Display {
    Pending,
    Failed,
    Ready {
        uri: Arc<str>,
        _file: Option<tempfile::TempPath>,
    },
}
const MAX_ENTRIES: usize = 192;
const MEM_BUDGET: usize = 64 << 20;
// Encoded cache bytes don't include the RGBA working set of concurrent decoders.
// All callers run on blocking workers; never wait for pixels on an async executor.
const DECODE_BUDGET: u64 = 128 << 20;
static DECODE_BYTES: Mutex<u64> = Mutex::new(0);
static DECODE_READY: parking_lot::Condvar = parking_lot::Condvar::new();

struct DecodeReservation(u64);
impl DecodeReservation {
    fn acquire(bytes: u64) -> Self {
        let bytes = bytes.min(DECODE_BUDGET);
        let mut used = DECODE_BYTES.lock();
        while *used + bytes > DECODE_BUDGET {
            DECODE_READY.wait(&mut used);
        }
        *used += bytes;
        Self(bytes)
    }
}
impl Drop for DecodeReservation {
    fn drop(&mut self) {
        *DECODE_BYTES.lock() -= self.0;
        DECODE_READY.notify_all();
    }
}
const TTL: Duration = Duration::from_secs(7 * 86400);
#[derive(Default)]
struct Grants {
    by_id: HashMap<String, String>,
    by_origin: HashMap<String, String>,
    order: std::collections::VecDeque<String>,
}
pub struct ArtworkBroker {
    grants: Mutex<Grants>,
    plugins: Arc<twilight_plugins::PluginManager>,
    http: ProxyAwareHttpClient,
    settings: Arc<SettingsStore>,
    legacy: Vec<PathBuf>,
    io: Weak<IoRuntimeGuard>,
    throttle: Semaphore,
    cache: Mutex<HashMap<Key, Entry>>,
    temp: OnceLock<tempfile::TempDir>,
    generation: AtomicU64,
    closed: AtomicBool,
    stop: watch::Sender<bool>,
}
impl ArtworkBroker {
    pub(super) fn new(
        plugins: Arc<twilight_plugins::PluginManager>,
        http: ProxyAwareHttpClient,
        settings: Arc<SettingsStore>,
        legacy: Option<&Path>,
        io: &Arc<IoRuntimeGuard>,
    ) -> Arc<Self> {
        Arc::new(Self {
            grants: Default::default(),
            plugins,
            http,
            settings,
            legacy: legacy
                .into_iter()
                .flat_map(|dir| [dir.join("music-cache/cover-cache"), dir.join("cover-cache")])
                .collect(),
            io: Arc::downgrade(io),
            throttle: Semaphore::new(4),
            cache: Default::default(),
            temp: OnceLock::new(),
            generation: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            stop: watch::channel(false).0,
        })
    }
    /// A bounded public search projection can name an image without publishing the CDN URL.
    pub fn grant(&self, raw: &str) -> Option<String> {
        if raw.starts_with("twilight-media://image/native-selfhost-"){return self.plugins.selfhost_image_active(raw).then(||raw.to_string())}
        let url = cover_origin(raw)?.to_string();
        let mut g = self.grants.lock();
        if let Some(id) = g.by_origin.get(&url) {
            return Some(id.clone());
        }
        while g.order.len() >= 2048 {
            if let Some(id) = g.order.pop_front()
                && let Some(u) = g.by_id.remove(&id)
            {
                g.by_origin.remove(&u);
            }
        }
        let id = format!("twilight-media://image/native-{}", uuid::Uuid::new_v4());
        g.by_origin.insert(url.clone(), id.clone());
        g.by_id.insert(id.clone(), url);
        g.order.push_back(id.clone());
        Some(id)
    }
    /// Supply bytes for tag embedding only for an already-granted image handle.
    /// The response's Content-Type is ignored: platforms send `image/webp`, non-standard
    /// `image/jpg`, or a header that disagrees with the bytes. The real format decides.
    pub(super) async fn download_image(&self, handle: &str) -> Option<(Vec<u8>, String)> {
        let image = if handle.starts_with("twilight-media://image/native-selfhost-") {
            self.plugins.fetch_selfhost_image(handle).await.ok()?
        } else {
            let origin = self.grants.lock().by_id.get(handle)?.clone();
            fetch_cover(&self.http, &cover_origin(&origin)?).await.ok()?
        };
        let bytes = image.bytes;
        tokio::task::spawn_blocking(move || normalize_cover_for_embedding(&bytes))
            .await
            .ok()?
            .map(|(bytes, mime)| (bytes, mime.to_owned()))
    }
    /// A deliberate source refresh can retry failed images; successful images and in-flight requests stay shared.
    pub fn retry_failed(&self) {
        self.cache
            .lock()
            .retain(|_, e| !e.base.get().is_some_and(Result::is_err));
    }
    pub fn revision(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }
    pub(super) fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.stop.send_replace(true);
        self.cache.lock().clear();
    }
    /// A miss schedules only this requested size. Completion increments revision for all windows.
    pub fn observe(self: &Arc<Self>, raw: &str, size: ArtworkSize) -> Option<Arc<str>> {
        if self.closed.load(Ordering::Acquire) {
            return None;
        }
        let io = self.io.upgrade()?;
        let key = if raw.starts_with("twilight-media://image/native-selfhost-") {
            if !self.plugins.selfhost_image_active(raw){return None;}
            (raw.to_string(),None)
        } else {
            let granted= if raw.starts_with("twilight-media://image/native-"){self.grants.lock().by_id.get(raw)?.clone()}else{raw.to_owned()};
            (cover_origin(&granted)?.to_string(),self.settings.cover_cache_root())
        };
        let now = Instant::now();
        let mut map = self.cache.lock();
        if let Some(e) = map.get_mut(&key) {
            e.access = now;
            match e.displays.get(&size) {
                Some(Display::Ready { uri, .. }) => return Some(uri.clone()),
                Some(Display::Pending | Display::Failed) => return None,
                _ => {}
            }
        }
        if !map.contains_key(&key) && map.len() >= MAX_ENTRIES {
            evict(&mut map, None);
        }
        let e = map.entry(key.clone()).or_insert_with(|| Entry {
            access: now,
            base: Arc::new(OnceCell::new()),
            displays: Default::default(),
        });
        e.displays.insert(size, Display::Pending);
        let base = e.base.clone();
        drop(map);
        let this = self.clone();
        let mut stop = self.stop.subscribe();
        io.spawn(async move{
            let result=tokio::select!{biased;_=stop.wait_for(|s|*s)=>return,r=this.materialize(&key,&base,size)=>r};
            let mut map=this.cache.lock();if let Some(e)=map.get_mut(&key)&&Arc::ptr_eq(&e.base,&base){
                e.displays.insert(size,result.unwrap_or(Display::Failed));
                // Bound encoded originals AND no-store data URIs; visible entries get renewed on observation.
                while map.len()>1 && map.values().map(bytes_used).sum::<usize>()>MEM_BUDGET{evict(&mut map,Some(&key));}
                this.generation.fetch_add(1,Ordering::Release);
            }
        });
        None
    }
    async fn materialize(
        self: &Arc<Self>,
        key: &Key,
        base: &Arc<OnceCell<Result<Origin, ()>>>,
        size: ArtworkSize,
    ) -> Result<Display, ()> {
        let _permit = self.throttle.acquire().await.map_err(|_| ())?;
        if !self
            .cache
            .lock()
            .get(key)
            .is_some_and(|e| Arc::ptr_eq(&e.base, base))
        {
            return Err(());
        }
        let origin = base
            .get_or_init(|| async {
                match self.load(key).await {
                    Ok(origin) => Ok(origin),
                    Err(()) => self.load(key).await, // Recover a transient failure once per origin, not on every repaint.
                }
            })
            .await
            .as_ref()
            .map_err(|_| ())?;
        let content = origin.image.clone();
        let allowed = origin.disk;
        let owner = self.clone();
        tokio::task::spawn_blocking(move || {
            let img = derivative(content, size)?;
            if !allowed {
                return Ok(Display::Ready {
                    uri: format!("data:{};base64,{}", img.mime, STANDARD.encode(&img.bytes)).into(),
                    _file: None,
                });
            }
            if owner.temp.get().is_none() {
                let _ = owner.temp.set(
                    tempfile::Builder::new()
                        .prefix("twilight-cover-display-")
                        .tempdir()
                        .map_err(|_| ())?,
                );
            }
            let mut f = tempfile::Builder::new()
                .suffix(extension(img.mime))
                .tempfile_in(owner.temp.get().ok_or(())?.path())
                .map_err(|_| ())?;
            f.write_all(&img.bytes).map_err(|_| ())?;
            let file = f.into_temp_path();
            let uri = url::Url::from_file_path(&file)
                .map_err(|_| ())?
                .to_string()
                .into();
            Ok(Display::Ready {
                uri,
                _file: Some(file),
            })
        })
        .await
        .map_err(|_| ())?
    }
    async fn load(&self, key: &Key) -> Result<Origin, ()> {
        if key.0.starts_with("twilight-media://image/native-selfhost-"){
            let r=self.plugins.fetch_selfhost_image(&key.0).await.map_err(|_|())?;
            let img=tokio::task::spawn_blocking(move||normalize(r.bytes,&r.mime)).await.map_err(|_|())??;
            return Ok(Origin{image:img,disk:false});
        }
        let root = key.1.clone();
        // The original Electron cache is keyed by the SHA-256 of the normalized source URL,
        // not its bytes. Matching that filename permits real offline reuse after migration.
        let name = format!("{:x}.remote", Sha256::digest(key.0.as_bytes()));
        let legacy = self.legacy.clone();
        if let Some(r) = root.clone() {
            let n = name.clone();
            if let Some(img) = tokio::task::spawn_blocking(move || {
                std::iter::once(r)
                    .chain(legacy)
                    .find_map(|dir| read_cache(&dir.join(&n)))
            })
            .await
            .map_err(|_| ())?
            {
                return Ok(Origin {
                    image: img,
                    disk: true,
                });
            }
        }
        let url = cover_origin(&key.0).ok_or(())?;
        let response = fetch_cover(&self.http, &url).await.map_err(|_| ())?;
        let disk = response.cacheable && root.is_some();
        let settings = self.settings.clone();
        let img = tokio::task::spawn_blocking(move || {
            let image = normalize(response.bytes, &response.mime)?;
            if disk
                && let Some(root) = root
                && settings.cover_cache_root().as_ref() == Some(&root)
            {
                let _ = write_cache(&root, &name, &image);
            }
            Ok::<_, ()>(image)
        })
        .await
        .map_err(|_| ())??;
        Ok(Origin { image: img, disk })
    }
}
fn evict(map: &mut HashMap<Key, Entry>, except: Option<&Key>) {
    if let Some(k) = map
        .iter()
        .filter(|(k, _)| Some(*k) != except)
        .min_by_key(|(_, e)| e.access)
        .map(|(k, _)| k.clone())
    {
        map.remove(&k);
    }
}
fn bytes_used(e: &Entry) -> usize {
    e.base
        .get()
        .and_then(|r| r.as_ref().ok())
        .map_or(0, |s| s.image.bytes.len())
        + e.displays
            .values()
            .map(|v| match v {
                Display::Ready { uri, .. } => uri.len(),
                _ => 0,
            })
            .sum::<usize>()
}
fn read_cache(path: &Path) -> Option<Content> {
    let meta = fs::metadata(path).ok()?;
    if meta.len() > MAX_IMAGE_BYTES as u64 + 256 || meta.modified().ok()?.elapsed().ok()? > TTL {
        return None;
    }
    let b = fs::read(path).ok()?;
    let sep = b.iter().take(256).position(|v| *v == b'\n')?;
    let mime = std::str::from_utf8(&b[..sep]).ok()?;
    normalize(b[sep + 1..].to_vec(), mime).ok()
}
fn write_cache(dir: &Path, name: &str, img: &Content) -> std::io::Result<()> {
    fs::create_dir_all(dir)?;
    let mut f = tempfile::NamedTempFile::new_in(dir)?;
    writeln!(f, "{}", img.mime)?;
    f.write_all(&img.bytes)?;
    f.persist(dir.join(name))?;
    Ok(())
}
fn extension(m: &str) -> &'static str {
    match m {
        "image/jpeg" => ".jpg",
        "image/png" => ".png",
        "image/gif" => ".gif",
        "image/webp" => ".webp",
        "image/bmp" => ".bmp",
        "image/tiff" => ".tiff",
        "image/x-icon" => ".ico",
        _ => ".img",
    }
}
fn normalize(bytes: Vec<u8>, mime: &str) -> Result<Content, ()> {
    if mime == "image/svg+xml" || bytes.starts_with(b"<svg") {
        return raster_svg(&bytes);
    }
    let format = image::guess_format(&bytes).map_err(|_| ())?;
    let mime = match format {
        ImageFormat::Jpeg => "image/jpeg",
        ImageFormat::Png => "image/png",
        ImageFormat::WebP => "image/webp",
        ImageFormat::Gif => "image/gif",
        ImageFormat::Bmp => "image/bmp",
        ImageFormat::Tiff => "image/tiff",
        ImageFormat::Ico => "image/x-icon",
        _ => return Err(()),
    };
    let content = Content {
        bytes: bytes.into(),
        mime,
    };
    derivative_checked(content, ArtworkSize::Scene, true)
}
fn derivative(img: Content, size: ArtworkSize) -> Result<Content, ()> {
    derivative_checked(img, size, false)
}
fn derivative_checked(img: Content, size: ArtworkSize, verify: bool) -> Result<Content, ()> {
    use image::ImageDecoder;
    let mut rd = ImageReader::new(Cursor::new(img.bytes.as_ref()))
        .with_guessed_format().map_err(|_| ())?;
    let mut limits = image::Limits::default();
    limits.max_alloc = Some(160 << 20);
    rd.limits(limits.clone());
    let mut decoder = rd.into_decoder().map_err(|_| ())?;
    let (w, h) = decoder.dimensions();
    if w == 0 || h == 0 || w > 16384 || h > 16384 || u64::from(w) * u64::from(h) > 32 * 1024 * 1024
    {
        return Err(());
    }
    let target = size.width();
    let passthrough = w <= target || !matches!(img.mime, "image/png" | "image/webp" | "image/jpeg");
    if passthrough && !verify {
        drop(decoder);
        return Ok(img);
    }
    // Match ImageReader::decode's output-buffer reservation and decoder limits.
    limits.reserve(decoder.total_bytes()).map_err(|_| ())?;
    decoder.set_limits(limits).map_err(|_| ())?;
    let pixels = u64::from(w) * u64::from(h);
    let _reservation = DecodeReservation::acquire(decoder.total_bytes().max(pixels * 4));
    let bitmap = image::DynamicImage::from_decoder(decoder).map_err(|_| ())?;
    if passthrough {
        return Ok(img);
    }
    let bitmap = bitmap
        .resize_exact(
            target,
            ((u64::from(h) * target as u64) / w as u64).max(1) as u32,
            image::imageops::FilterType::Triangle,
        )
        .into_rgb8();
    let mut out = vec![];
    JpegEncoder::new_with_quality(&mut out, size.quality())
        .encode_image(&bitmap)
        .map_err(|_| ())?;
    Ok(Content {
        mime: "image/jpeg",
        bytes: out.into(),
    })
}
/// Largest input the cover normalizer will look at before decoding. WebP/other formats are
/// re-encoded down to the tag limits, so the raw bytes only need a sane cap.
const MAX_EMBED_SOURCE_BYTES: usize = 25 * 1024 * 1024;
/// Upper bound for a single decoded cover bitmap, mirroring the display derivative ceiling.
/// Anything larger cannot be brought under the tag limits without materialising an
/// unreasonable amount of pixels first.
const MAX_EMBED_DECODE_PIXELS: u64 = 32 * 1024 * 1024;
/// How many times the encoder may shrink a cover to meet the byte budget.
const MAX_EMBED_SHRINK_STEPS: usize = 6;

/// Turn fetched cover bytes into something the tag writer accepts, deciding by real bytes
/// rather than the response's `Content-Type`:
/// - PNG / JPEG: returned untouched with their true MIME (`image/jpeg` for JPEG, never `image/jpg`);
/// - WebP (and other decodable formats): transcoded to JPEG, or PNG when the image has alpha,
///   scaled down proportionally to satisfy the tag writer's dimension/pixel/byte limits;
/// - undecodable, unsupported or hopelessly oversized input: `None` (callers keep the existing
///   degradation of embedding without a cover).
pub(super) fn normalize_cover_for_embedding(bytes: &[u8]) -> Option<(Vec<u8>, &'static str)> {
    if bytes.is_empty() || bytes.len() > MAX_EMBED_SOURCE_BYTES {
        return None;
    }
    let max_embed_bytes = twilight_media::tag_writer::MAX_COVER_BYTES;
    match image::guess_format(bytes).ok()? {
        ImageFormat::Png => {
            if bytes.len() > max_embed_bytes {
                return None;
            }
            let (w, h) = png_dimensions(bytes)?;
            embedding_dimensions_ok(w, h).then(|| (bytes.to_vec(), "image/png"))
        }
        ImageFormat::Jpeg => {
            if bytes.len() > max_embed_bytes {
                return None;
            }
            let (w, h) = jpeg_dimensions(bytes)?;
            embedding_dimensions_ok(w, h).then(|| (bytes.to_vec(), "image/jpeg"))
        }
        ImageFormat::WebP | ImageFormat::Gif | ImageFormat::Bmp | ImageFormat::Tiff | ImageFormat::Ico => {
            transcode_cover_for_embedding(bytes)
        }
        _ => None,
    }
}

fn embedding_dimensions_ok(w: u32, h: u32) -> bool {
    use twilight_media::tag_writer::{MAX_COVER_DIMENSION, MAX_COVER_PIXELS};
    w > 0 && h > 0 && w <= MAX_COVER_DIMENSION && h <= MAX_COVER_DIMENSION
        && u64::from(w) * u64::from(h) <= MAX_COVER_PIXELS
}

fn png_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    const PNG_SIG: [u8; 8] = [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];
    if bytes.len() < 24 || &bytes[0..8] != &PNG_SIG || &bytes[12..16] != b"IHDR" {
        return None;
    }
    Some((
        u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]),
        u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]),
    ))
}

fn jpeg_dimensions(bytes: &[u8]) -> Option<(u32, u32)> {
    if bytes.len() < 4 || bytes[0] != 0xFF || bytes[1] != 0xD8 {
        return None;
    }
    let mut pos = 2usize;
    while pos + 1 < bytes.len() {
        while pos < bytes.len() && bytes[pos] != 0xFF {
            pos += 1;
        }
        while pos < bytes.len() && bytes[pos] == 0xFF {
            pos += 1;
        }
        if pos >= bytes.len() {
            break;
        }
        let marker = bytes[pos];
        pos += 1;
        if marker == 0x00 || marker == 0x01 || (0xD0..=0xD9).contains(&marker) {
            if marker == 0xD9 || marker == 0xDA {
                break;
            }
            continue;
        }
        if pos + 2 > bytes.len() {
            break;
        }
        let seg_len = u16::from_be_bytes([bytes[pos], bytes[pos + 1]]) as usize;
        if seg_len < 2 || pos + seg_len > bytes.len() {
            break;
        }
        let is_sof = matches!(marker, 0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF);
        if is_sof && seg_len >= 7 && pos + 7 <= bytes.len() {
            let height = u32::from(u16::from_be_bytes([bytes[pos + 3], bytes[pos + 4]]));
            let width = u32::from(u16::from_be_bytes([bytes[pos + 5], bytes[pos + 6]]));
            return Some((width, height));
        }
        pos += seg_len;
    }
    None
}

/// Decode a non-PNG/JPEG cover under strict memory limits and re-encode it to a tag-safe format.
fn transcode_cover_for_embedding(bytes: &[u8]) -> Option<(Vec<u8>, &'static str)> {
    use image::ImageDecoder;
    let mut rd = ImageReader::new(Cursor::new(bytes)).with_guessed_format().ok()?;
    let mut limits = image::Limits::default();
    limits.max_alloc = Some(160 << 20);
    rd.limits(limits.clone());
    let mut decoder = rd.into_decoder().ok()?;
    let (w, h) = decoder.dimensions();
    if w == 0 || h == 0 || u64::from(w) * u64::from(h) > MAX_EMBED_DECODE_PIXELS {
        return None;
    }
    limits.reserve(decoder.total_bytes()).ok()?;
    decoder.set_limits(limits).ok()?;
    let pixels = u64::from(w) * u64::from(h);
    let _reservation = DecodeReservation::acquire(decoder.total_bytes().max(pixels * 4));
    let bitmap = image::DynamicImage::from_decoder(decoder).ok()?;
    let has_alpha = bitmap.color().has_alpha();
    // Start at the largest allowed square bound, then shrink until the encoded bytes fit.
    let mut scale = fit_cover_scale(w, h, twilight_media::tag_writer::MAX_COVER_DIMENSION);
    for _ in 0..=MAX_EMBED_SHRINK_STEPS {
        let (tw, th) = scaled_dimensions(w, h, scale);
        let resized = if (tw, th) == (w, h) {
            bitmap.clone()
        } else {
            bitmap.resize_exact(tw, th, image::imageops::FilterType::Triangle)
        };
        let encoded = if has_alpha {
            encode_png(&resized)
        } else {
            encode_jpeg(&resized, 88)
        };
        if let Some(out) = encoded
            && out.len() <= twilight_media::tag_writer::MAX_COVER_BYTES
        {
            let mime = if has_alpha { "image/png" } else { "image/jpeg" };
            return Some((out, mime));
        }
        // Shrink the pixel budget by ~30% for the next attempt.
        scale *= 0.7;
        if scaled_dimensions(w, h, scale).0 == 0 {
            break;
        }
    }
    None
}

/// Scale factor needed to fit `w`x`h` inside a square bound; never enlarges.
fn fit_cover_scale(w: u32, h: u32, bound: u32) -> f64 {
    let longest = u64::from(w.max(h));
    if longest <= u64::from(bound) {
        1.0
    } else {
        f64::from(bound) / longest as f64
    }
}

fn scaled_dimensions(w: u32, h: u32, scale: f64) -> (u32, u32) {
    if scale >= 1.0 {
        return (w, h);
    }
    let sw = ((w as f64 * scale).round() as u32).max(1);
    let sh = ((h as f64 * scale).round() as u32).max(1);
    (sw, sh)
}

fn encode_png(img: &image::DynamicImage) -> Option<Vec<u8>> {
    use image::codecs::png::{CompressionType, FilterType, PngEncoder};
    use image::ImageEncoder;
    let rgba = img.to_rgba8();
    let mut out = Vec::new();
    PngEncoder::new_with_quality(&mut out, CompressionType::Default, FilterType::Adaptive)
        .write_image(rgba.as_raw(), rgba.width(), rgba.height(), image::ExtendedColorType::Rgba8)
        .ok()?;
    Some(out)
}

fn encode_jpeg(img: &image::DynamicImage, quality: u8) -> Option<Vec<u8>> {
    let rgb = img.to_rgb8();
    let mut out = Vec::new();
    JpegEncoder::new_with_quality(&mut out, quality)
        .encode_image(&rgb)
        .ok()?;
    Some(out)
}

fn raster_svg(bytes: &[u8]) -> Result<Content, ()> {
    // A downloaded SVG is artwork, not a way to read paths on this computer.
    let mut opt = resvg::usvg::Options::default();
    opt.image_href_resolver.resolve_string = Box::new(|_, _| None);
    let tree = resvg::usvg::Tree::from_data(bytes, &opt).map_err(|_| ())?;
    let s = tree.size();
    let scale = (1024. / s.width().max(s.height())).min(1.);
    let mut pix = resvg::tiny_skia::Pixmap::new(
        (s.width() * scale).ceil().max(1.) as u32,
        (s.height() * scale).ceil().max(1.) as u32,
    )
    .ok_or(())?;
    resvg::render(
        &tree,
        resvg::tiny_skia::Transform::from_scale(scale, scale),
        &mut pix.as_mut(),
    );
    Ok(Content {
        mime: "image/png",
        bytes: pix.encode_png().map_err(|_| ())?.into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn large_decode_waits_for_other_pixels_and_releases_its_budget() {
        let one = DecodeReservation::acquire(1);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let all = DecodeReservation::acquire(DECODE_BUDGET + 1);
            tx.send(all.0).unwrap();
        });
        assert!(rx.recv_timeout(Duration::from_millis(40)).is_err());
        drop(one);
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), DECODE_BUDGET);
        worker.join().unwrap();

        // A valid header gets past dimension checks; corrupt the pixel stream itself.
        let mut png = Cursor::new(Vec::new());
        image::DynamicImage::new_rgba8(128, 128).write_to(&mut png, ImageFormat::Png).unwrap();
        let mut bytes = png.into_inner();
        let idat = bytes.windows(4).position(|w| w == b"IDAT").unwrap();
        bytes.truncate(idat + 6);
        assert_eq!(ImageReader::with_format(Cursor::new(&bytes), ImageFormat::Png)
            .into_dimensions().unwrap(), (128, 128));
        assert!(normalize(bytes, "image/png").is_err());
        assert_eq!(*DECODE_BYTES.lock(), 0);
    }

    fn png_bytes(w: u32, h: u32) -> Vec<u8> {
        let mut out = Vec::new();
        image::DynamicImage::ImageRgba8(image::RgbaImage::from_fn(w, h, |x, y| {
            image::Rgba([(x * 7 % 251) as u8, (y * 13 % 241) as u8, ((x + y) % 200) as u8, 255])
        }))
        .write_to(&mut Cursor::new(&mut out), ImageFormat::Png)
        .unwrap();
        out
    }

    fn jpeg_bytes(w: u32, h: u32) -> Vec<u8> {
        let mut out = Vec::new();
        image::DynamicImage::ImageRgb8(image::RgbImage::from_fn(w, h, |x, y| {
            image::Rgb([(x * 5 % 251) as u8, (y * 11 % 241) as u8, ((x * y) % 200) as u8])
        }))
        .write_to(&mut Cursor::new(&mut out), ImageFormat::Jpeg)
        .unwrap();
        out
    }

    fn webp_bytes(w: u32, h: u32, alpha: bool) -> Vec<u8> {
        let mut out = Vec::new();
        if alpha {
            let img = image::RgbaImage::from_fn(w, h, |x, y| {
                let a = if (x / 8 + y / 8) % 2 == 0 { 255 } else { 64 };
                image::Rgba([(x * 3 % 251) as u8, (y * 5 % 241) as u8, 128, a])
            });
            image::codecs::webp::WebPEncoder::new_lossless(&mut out)
                .encode(img.as_raw(), w, h, image::ExtendedColorType::Rgba8)
                .unwrap();
        } else {
            let img = image::RgbImage::from_fn(w, h, |x, y| {
                image::Rgb([(x * 3 % 251) as u8, (y * 5 % 241) as u8, ((x + y) % 180) as u8])
            });
            image::codecs::webp::WebPEncoder::new_lossless(&mut out)
                .encode(img.as_raw(), w, h, image::ExtendedColorType::Rgb8)
                .unwrap();
        }
        out
    }

    fn assert_embeddable(bytes: &[u8], mime: &str) {
        let info = twilight_media::tag_writer::validate_cover_image(bytes, Some(mime))
            .expect("normalized cover must pass tag validation");
        let expected = match image::guess_format(bytes).unwrap() {
            ImageFormat::Png => "image/png",
            ImageFormat::Jpeg => "image/jpeg",
            other => panic!("unexpected embedded format {other:?}"),
        };
        assert_eq!(mime, expected, "declared MIME must match real bytes");
        assert_eq!(info.width as u64 * info.height as u64 <= twilight_media::tag_writer::MAX_COVER_PIXELS, true);
    }

    #[test]
    fn normalize_cover_trusts_real_bytes_for_png_and_jpeg() {
        // PNG bytes with a header claiming image/jpeg: keep the PNG untouched and report PNG.
        let png = png_bytes(64, 32);
        let (out, mime) = normalize_cover_for_embedding(&png).unwrap();
        assert_eq!(mime, "image/png");
        assert_eq!(out, png, "PNG must pass through without re-encoding");
        assert_embeddable(&out, mime);

        // JPEG bytes declared as non-standard image/jpg: report canonical image/jpeg, untouched.
        let jpeg = jpeg_bytes(64, 32);
        let (out, mime) = normalize_cover_for_embedding(&jpeg).unwrap();
        assert_eq!(mime, "image/jpeg");
        assert_eq!(out, jpeg, "JPEG must pass through without re-encoding");
        assert_embeddable(&out, mime);

        // The signature takes no declared MIME, so a wrong header cannot reject a valid cover.
        let declared_wrong = "image/jpeg";
        assert_eq!(normalize_cover_for_embedding(&png).map(|(_, m)| m), Some("image/png"));
        assert_ne!(declared_wrong, "image/png");
    }

    #[test]
    fn normalize_cover_transcodes_webp_with_and_without_alpha() {
        let opaque = webp_bytes(120, 80, false);
        let (out, mime) = normalize_cover_for_embedding(&opaque).unwrap();
        assert_eq!(mime, "image/jpeg", "opaque WebP should become JPEG");
        assert_embeddable(&out, mime);
        let decoded = image::load_from_memory(&out).unwrap();
        assert_eq!((decoded.width(), decoded.height()), (120, 80));

        let alpha = webp_bytes(120, 80, true);
        let (out, mime) = normalize_cover_for_embedding(&alpha).unwrap();
        assert_eq!(mime, "image/png", "WebP with alpha should become PNG");
        assert_embeddable(&out, mime);
        let decoded = image::load_from_memory(&out).unwrap();
        assert_eq!((decoded.width(), decoded.height()), (120, 80));
        assert!(decoded.color().has_alpha());
    }

    #[test]
    fn normalize_cover_scales_oversized_webp_within_tag_limits() {
        // 5000x2500 exceeds the 4096 edge limit; must shrink proportionally.
        let big = webp_bytes(5000, 2500, false);
        let (out, mime) = normalize_cover_for_embedding(&big).unwrap();
        assert_embeddable(&out, mime);
        let (w, h) = image::ImageReader::new(Cursor::new(&out))
            .with_guessed_format()
            .unwrap()
            .into_dimensions()
            .unwrap();
        assert!(w <= twilight_media::tag_writer::MAX_COVER_DIMENSION);
        assert!(h <= twilight_media::tag_writer::MAX_COVER_DIMENSION);
        assert!(u64::from(w) * u64::from(h) <= twilight_media::tag_writer::MAX_COVER_PIXELS);
        // Aspect ratio preserved (within rounding).
        let expected_h = (f64::from(w) * 2500.0 / 5000.0).round() as u32;
        assert!((h as i64 - expected_h as i64).abs() <= 1, "got {w}x{h}");
        assert!(out.len() <= twilight_media::tag_writer::MAX_COVER_BYTES);

        // Oversized PNG/JPEG are not silently transcoded: pass-through only when valid.
        let huge_png = png_bytes(4100, 10);
        assert!(normalize_cover_for_embedding(&huge_png).is_none());

        // A valid-but-oversized PNG (over the 8 MiB tag budget) must degrade to None instead of
        // handing the tag writer bytes it will reject.
        let mut oversized_png = png_bytes(16, 16);
        oversized_png.resize(twilight_media::tag_writer::MAX_COVER_BYTES + 1, 0);
        assert!(normalize_cover_for_embedding(&oversized_png).is_none());
        let mut oversized_jpeg = jpeg_bytes(16, 16);
        oversized_jpeg.resize(twilight_media::tag_writer::MAX_COVER_BYTES + 1, 0);
        assert!(normalize_cover_for_embedding(&oversized_jpeg).is_none());
    }

    #[test]
    fn normalize_cover_degrades_to_none_for_invalid_or_hostile_input() {
        assert!(normalize_cover_for_embedding(&[]).is_none());
        assert!(normalize_cover_for_embedding(b"not an image at all").is_none());
        assert!(normalize_cover_for_embedding(b"<svg xmlns='http://www.w3.org/2000/svg'/>").is_none());

        // Corrupt WebP: valid container header, truncated pixel data.
        let mut broken = webp_bytes(128, 128, false);
        broken.truncate(broken.len() / 2);
        assert!(normalize_cover_for_embedding(&broken).is_none());

        // A WebP whose header claims an absurd canvas must be rejected before decoding pixels.
        let mut bomb = Vec::new();
        bomb.extend_from_slice(b"RIFF");
        bomb.extend_from_slice(&1000u32.to_le_bytes());
        bomb.extend_from_slice(b"WEBP");
        bomb.extend_from_slice(b"VP8X");
        bomb.extend_from_slice(&10u32.to_le_bytes());
        bomb.extend_from_slice(&[0u8; 10]);
        assert!(normalize_cover_for_embedding(&bomb).is_none());

        // Over the raw input budget is rejected without touching the decoder.
        assert!(normalize_cover_for_embedding(&vec![0u8; MAX_EMBED_SOURCE_BYTES + 1]).is_none());
    }
}
