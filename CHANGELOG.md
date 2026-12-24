# Changelog

All notable user-visible changes to Panoptikon are documented here. Release
sections are maintained newest first and are published verbatim as GitHub and
Desktop release notes.

## [Unreleased]

### Highlights

You no longer need to pick batch sizes. Panoptikon starts each model small,
measures how much memory a batch needs and how fast it runs, and grows it
while that helps and the memory is free. When another program takes memory,
batches shrink. When a batch runs out of memory or crashes the model's
worker, the job continues with smaller ones; if that keeps happening, it
stops. This covers NVIDIA and AMD GPUs, Apple Silicon and the CPU.

**AMD support is less tested than the rest.** It was last tested on real
cards in October 2026, on an earlier build of this release. Please report
problems.

### Before you upgrade

- **Back up your data and configuration first.** Databases are upgraded on
  the first start, and an older version can refuse to open them afterwards.
  See "Upgrading" in the
  [README](https://github.com/reasv/panoptikon#upgrading) for what to copy,
  and for a way back without a backup.
- **Batch sizes become Auto.** On the first start, a stored batch size that
  matches an old default is removed. Any other number you set stays, as a
  maximum. Models without their own number can inherit the maximum of their
  group. The log lists the limits that were kept.
- **CLAP audio embeddings should be rebuilt.** Earlier releases gave these
  models audio at the wrong sample rate, which makes audio search worse.
  Nothing is deleted for you: old embeddings stay searchable, and the
  README describes how to delete and rebuild them.

### Added

- **Automatic batch sizes**, with an optional maximum per model, group or
  schedule on the Scan page. What was learned about a model is kept for the
  next start, and values for many models and GPUs are included.
- **Models share the memory of a GPU.** Several models can be loaded and used
  at once without taking each other's memory. `[inference_local.vram]` sets
  how much stays free for other programs. In the Desktop app this is the new
  **GPU memory** setting.
- **`batch_sizing = "throughput"`** for machines that do nothing else: larger
  batches for smaller gains in speed. The default, `"balanced"`, keeps more
  memory free for other programs. The Desktop app has it under **Advanced**.
- **An AMD (ROCm) Docker image**, `ghcr.io/reasv/panoptikon:latest-rocm`,
  with its own compose file. Whisper runs on the CPU there.
- **Jobs that finish with some files failed are shown as `partial`**, and
  the Scan page links to the errors of each job. Files that failed because of
  a passing problem are tried again by the next run.
- **The Desktop app shows failed setups and the active accelerator**, and
  can switch it. On Windows it also points out the NVIDIA driver setting that
  slows a full GPU down instead of reporting that it is full.
- `accelerator = "mps"` selects the GPU of an Apple Silicon Mac explicitly,
  and `"cpu"` now turns it off.
- `max_concurrent_loads` and `load_failure_cooldown_secs` control how models
  load and how soon a failed load is tried again. The Desktop app has them
  under **Advanced**, next to its GPU memory setting.
- `max_tracks` in a model's `input_spec` lets transcription and audio
  embeddings use more than a file's main audio track.

### Changed

- **Qwen3-VL embedding models use half the memory** on NVIDIA cards from the
  RTX 30 series on, and on AMD cards that support bf16. They now load in the
  precision their weights ship in. New embeddings differ very slightly from
  stored ones and work together with them.
- **Qwen3-VL embedding models use the GPU of Apple Silicon Macs.** They used
  to run on the CPU there.
- **A model that keeps failing is paused.** After several crashes in a row the
  job stops, and the model is not loaded again for five minutes. When a GPU
  has no memory left for even one item, the first pause is two seconds and
  each further one twice as long, and a running job waits about two and a
  half minutes for the memory. On the CPU, a Mac or an AMD APU, a model that
  needs more than the machine's memory, less 2 to 16 GB kept free, is not
  loaded.
- **A GPU that PyTorch cannot find gives an error.** The model used to run on
  the CPU instead. This mostly affects AMD cards, and NVIDIA cards after a
  driver update without a restart. To use the CPU on purpose, set
  `accelerator = "cpu"`, or `devices = ["cpu"]` in a model's `config`.
- **A remote inference server is more reliable.** A server that stops
  answering is noticed after about 50 seconds instead of blocking the job,
  requests a proxy finds too large are split, and requests can be sent over
  HTTP/2. Run the same version on both sides. The README has a new section
  on setting this up, including behind a reverse proxy.
- **The Docker images run under any user in group 0**, and all downloaded
  models are kept on the cache volume. They look for `data` in `/app` even
  if you set another working directory (`-w`), and start with an empty
  library if it is not there.
- **A database the server cannot write stops the start** with a message that
  names the file and its owner. If it is only a spare user database, or an
  index linked from elsewhere, the server starts without it and logs a warning.

### Fixed

- One file that crashes a model no longer fails the files processed with it.
  They are retried separately, and only that file is listed as failed.
- Finished results are kept for up to five minutes while another program locks
  the database. Some used to be lost after a few seconds.
- On Windows, large models no longer fill the GPU until it slows down many
  times over.
- Qwen3-VL and Nemotron image embeddings no longer need several times the
  usual memory when large and very small images are processed together.
  Such batches are also up to four times faster.
- `dots_ocr` loads again. It needs FlashAttention 2, which Panoptikon does
  not install.
- Video processing works with ffmpeg 9, and animated image previews with
  ffmpeg versions older than 5.1.
- On NixOS, a model killed for using too much memory no longer takes the
  whole service down.

### Known limits

- A prediction that never returns blocks its job until you cancel the job.
  The log warns after 8 minutes.
- Loading Qwen3-VL 8B on an NVIDIA card older than the RTX 30 series takes
  about 31 GB of system RAM.
- If `data/inferio` belongs to another user, such as root, what was learned
  about batch sizes is not saved. The log warns.
- Behind a proxy that cuts the connection instead of answering 413, a file
  that is too large for the proxy fails again in every run.
- On nearly full GPUs, docTR with very large pages, and the first batch of a
  model on an AMD card, can run out of memory. The batch is then repeated in
  smaller parts.
- On an AMD card under WSL, Panoptikon cannot see how much memory is free. The
  log says so at the start.

## [v0.1.10] - 2026-09-28

### Changed

- **Nix installs no longer offer updates they cannot install.** Nix builds
  of the server and the Desktop app now leave updating to Nix: the
  server's startup update check and `panoptikon update`, and the Desktop
  app's update checks and installer, are turned off in those builds. To
  update a Nix install, move your flake input to the newer release tag.
- **The Nix flake now pins a current nixpkgs** (from late September, up
  from late July), so Nix builds use newer dependencies.

### Fixed

- **Danbooru tag matching works again.** Danbooru's Cloudflare protection
  had started rejecting Panoptikon's lookups, so tag matching skipped every
  image. Lookups now identify themselves as Panoptikon and are accepted.
  Images skipped while this was broken are picked up again by the next
  Danbooru tagging run.
- **The Nix Desktop package builds again.** In v0.1.9 the Desktop package
  for Nix failed to build because it did not include the PDF rendering
  library the Desktop app ships with. It now bundles the same pinned
  PDFium build as the other Desktop releases, pinned for both x86_64 and
  aarch64 Linux.

## [v0.1.9] - 2026-09-28

### Highlights

The biggest change in this release is performance. The web client has been
overhauled to be dramatically more efficient, and the search grid now
scrolls smoothly even on high refresh rate displays, where it previously
struggled to keep up. Much of that comes from new thumbnails sized to the
cells that show them, but just as much comes from work inside the client:
pages no longer re-render hundreds of hidden controls on every click, scroll
or URL change, grid cells only build their buttons once you reach them,
loading placeholders are much cheaper to draw, scrolling no longer grows
slower the longer you scroll, and opening the sidebar or working next to a
large pinboard no longer stalls the page.

That speed is also what made continuous scrolling possible. Instead of
paging, the search grid can now show the whole result set as one continuous
list that loads around your position as you scroll, with a scrollbar that
jumps anywhere in it. For now it is a toggle in the results header, and it
may become the default view in a future release.

Video is the other big area. Videos your browser cannot play are converted
by the server when you press play, any video or part of one can be saved as
a clip, the player was rebuilt with trimming, fullscreen and keyboard
controls in the gallery, videos can be previewed on hover in the grid, and
TikTok end cards are detected and skipped.

The search grid also has an adjustable cell size and plays animated images.
Pinboards gain a uniform layout, moving and scaling selections as a group,
animated exports, remembered video playback, and a maximized view you can
search and pin from without leaving it. Files can now be copied to the
clipboard, not just their paths, and rotated photos and videos are indexed
the right way up.

**Expect a long first scan after upgrading.** The next scan of each library
generates new thumbnails for every existing item: several sizes per image,
video loops for animated images, and smaller copies of large images for the
gallery. This happens once, but it takes a while on large libraries, and
depending on your library each database's thumbnail storage can grow
substantially, potentially to around double its previous size.

### Added

- **The maximized pinboard is now a self-contained workspace: search,
  browse and pin without leaving it.** Moving the mouse to the bottom edge
  reveals a full compact search panel - the same gesture that reveals the
  toolbar at the top: the search bar with live result count, the
  side-scrolling thumbnail strip from the gallery, and the page bar
  beneath it. Results can be dragged straight onto the board, pinned with
  their pin button, or shift-click carried - no more restoring the board
  to add items. Each thumbnail has a preview button on its top edge:
  hovering it shows that item large over the board, and clicking it opens
  the full viewer - the gallery's picture with everything it can do,
  including video playback, which until now needed an item to be pinned
  first. The viewer stays on the item you have selected and follows every
  card click, arrow key and page jump; hovering another thumbnail's
  preview button peeks at that item over the top without disturbing what
  is playing underneath. Previews and the viewer are sized to the picture
  rather than to a fixed rectangle, so nothing is framed in empty space,
  and both get out of the way while an item is dragged onto the board.
  The paged/scroll browsing switch is in the panel too, next to the page
  bar. The left edge works the same way for the search sidebar (filters,
  file details, similar items).
  Both panels slide away when the pointer leaves - including while
  dragging an item onto the board, where the panel gets out of the way of
  the drop - unless pinned open: click the edge, use the panel's pin
  button (Ctrl+Shift+F for the search panel), or simply interact with the
  panel, and it stays while you work the board. Selection and position are
  the same as the normal page in both directions: browse to an item while
  maximized and the gallery is on it after restoring, and vice versa.
  While both panels are hidden, searching stays paused exactly as
  maximizing has always guaranteed.

- **Scroll browsing: the page bar now tracks the thumbnail strip live.**
  With the gallery open in scroll browsing (and in the new maximized
  search panel), panning the thumbnail strip moves the page-bar highlight
  as pages scroll past, the way grid scrolling always has - previously it
  only updated when an item was selected.

- **The search grid's cell size is now adjustable.** A Cell Size button next
  to the browsing-mode toggle in the results header opens a slider for the
  cell width in pixels, with "Use automatic size" to go back to the
  window-dependent default. Changing the size also rescales the page size so
  a page stays the same number of screenfuls - turn on "Keep page size" to
  keep it fixed instead.

- **Animated images play in the search grid as lightweight video loops.**
  GIFs, animated WebPs and animated AVIFs are turned into a compact looping
  video at scan time, and the grid and the gallery's filmstrip play that
  instead of the file itself - previously a GIF was loaded into the grid as
  its full original file. Whether they play all the time or only while the
  pointer rests on them is an "Animated images" setting in the Cell Size
  popover, remembered separately for small cells (under 200 px, where it
  defaults to On hover) and larger ones (default Always); a system
  reduced-motion preference makes On hover the default everywhere. A play
  badge marks video and animated thumbnails in the grid and the
  filmstrip.

- **Videos can be previewed right in the grid.** Resting the pointer on a
  video thumbnail's play badge (or clicking it) plays a muted preview in the
  cell, and the filmstrip does the same; a progress ring on the badge shows
  it starting. The Cell Size popover controls it: "Video previews" chooses
  Off, Originals (play the file itself, or just its first 16 seconds when the
  file is large), or All (additionally lets the server make a short 480p
  preview of videos your browser cannot play), and "Start on" switches the
  trigger from the play button to the whole card. Previews stop before a
  detected TikTok end card while outro skip is on. Server operators control
  the cost with `[transcode] hover_preview` (`"auto"`, the default, converts
  only where a hardware encoder works; `"on"`, `"off"`) and
  `hover_preview_max_bytes` (default 16 MiB: larger files are cut or
  converted rather than played whole); an access policy can turn previews off
  entirely with `[policies.<name>.client] hover_preview = false`.

- **Pinboard videos remember whether they were playing.** Playing, pausing,
  muting or changing the volume of a pinned video is now saved with the
  board, so reloading or reopening it starts the videos that were playing
  again, each with its own mute and volume. If the browser blocks sound on load, they
  start muted and unmute on your first click or key press. Boards saved by
  earlier versions behave exactly as before until a video on them is played.

- **The gallery headers show the file size**, alongside the other file
  details, and the gallery, the maximized board's viewer and the grid cards
  now share the same one-line metadata summary.

- **The Pinboard tab (in the grid and in the gallery header) has its own
  Maximize and uniform-layout buttons**, so a board can be maximized or switched between mosaic and
  uniform auto-layout without opening its menu. Pinboard menu entries now
  explain what they do when hovered.

- **A new Thumbnail Formats scan setting** chooses which image formats the
  scan may store thumbnails in (JPEG and WebP by default).

- **Animated images play in animated exports.** GIFs, animated WebPs and
  animated AVIFs on a pinboard now render as looping clips in the animated
  mosaic export and the single-item clip save, exactly like videos: the
  longest animation sets the output length ("play the longest once"), and
  shorter ones loop to fill. Previously they were frozen to their first
  frame - and a board containing an animated WebP failed the animated
  export outright, since no ffmpeg build can decode animated WebP; those
  now play through a built-in decoder bridge. Existing libraries pick this
  up automatically: the next scan measures each animated image's length
  once, with no re-indexing needed.

- **Pinboard: a Uniform layout that makes every item the same size.** The
  new Uniform verb lays items out in identical cells in reading order -
  available for the whole board (Layout menu) and for a selection of two or
  more items (selection toolbar and context menu), which tiles the
  selection's own bounding box. The cell shape is chosen automatically to
  crop the set as little as possible, and Reroll cycles through the
  alternative shapes. Auto-layout can now keep a board uniform as pins come
  and go: a new "Uniform Auto-Layout" board setting - also in the maximized
  board's toolbar, next to Gravity - switches the automatic packing from the
  mosaic to identical cells, and can be saved as a new-board default. Like
  the mosaic, it stretches cells to fill the screen only when that suits the
  items' shapes: a board of one or two items keeps them close to their own
  proportions rather than stretching them to the whole screen. Locked and
  anchored items stay exactly where they are - the cells flow
  around them.

- **Pinboard selections can now be moved and scaled as one group.** The new
  Scale & Move verb (selection toolbar and context menu) draws a bounding box
  around the selected items: drag its interior to move the whole group, drag
  its corner handles to scale everything together proportionally, or its edge
  handles to stretch along one axis. Items keep their relative positions and
  sizes, the gesture stops when the smallest item reaches the minimum pin
  size, and each release is one undo step (browser Back). Esc or a click
  outside the box finishes the session.

- **Videos the browser cannot decode now play anyway.** Pressing play on such
  a video (an HEVC capture, say) has the server convert it to a
  browser-friendly MP4: you see your position in the conversion queue, then
  live progress, and playback starts when the file is ready. Finished
  conversions land in a shared on-disk cache with a configurable location and
  size cap, so each video is converted once - not per viewer or per session.
  - Conversion uses your GPU's hardware encoder when one actually works:
    NVIDIA NVENC, AMD AMF, and Intel Quick Sync are validated with a real
    one-frame test encode, because encoders often list as available but fail.
    Software x264 is the fallback everywhere. The Docker images now request
    the NVIDIA `video` driver capability, so NVENC works there out of the box.
  - Every file's video and audio codec is now indexed as searchable item
    metadata, exposed in the API and PQL; existing items are filled in by
    their next scan.
  - Access policies gained `video_transcode` and `video_compose` capabilities
    gating the new `/api/video` endpoints.
- **Any video - or any part of one - can be downloaded as a clip.** The
  gallery player gained a download button and pin menus gained download rows:
  export the current trim (or the whole video) as MP4, WebM, animated WebP,
  or animated AVIF, as a quality preset or a fast preset that uses the
  hardware encoder. If the video has a detected TikTok end card, exports cut
  it off by default. Animated image formats are duration-capped. Custom
  presets defined in the server config (`[transcode.profiles.<name>]`) appear
  in the menus automatically.
  - Animated AVIF is new alongside animated WebP: smaller files, and browsers
    and Matrix animate it - but Discord shows it as a still, so WebP remains
    the choice for Discord.
  - A "Web version" row appears once a browser-playback conversion of the
    video exists, so you can save the already-converted MP4 instead of
    re-encoding from scratch.
- **The video player was redesigned from scratch.** Gallery and pinboard
  videos share one new control surface: a full-width timeline at the bottom
  edge with a control row above it - play/pause, a volume slider that
  remembers your level, a time readout, trim, fullscreen, and a menu with
  playback speed (0.25x-2x), native controls, and Download original. The
  surface fades out after a moment of cursor stillness and returns on
  movement.
  - Fullscreen works from the gallery and from any pin (F/Esc); arrow keys
    keep navigating between items while fullscreen.
  - Trimming, previously pinboard-only, now works in the gallery too: the
    trim button opens a popover with Set start / Set end and one-frame
    stepping. A gallery trim lives in the URL and is stamped onto any pin you
    create from the item; later gallery edits leave the pin alone.
  - Gallery keyboard map: Space/K play-pause, M mute, F fullscreen, I/O set
    trim start/end (Shift clears), `,`/`.` frame-step, J/L seek 5s, `<`/`>`
    playback speed, arrows navigate items.
  - Clicking a playing gallery video toggles play/pause in the center strip
    while the sides still navigate; images and idle videos keep the plain
    navigation halves.
- **Choose what happens when a gallery video ends.** A new player button
  cycles between loop (the old behavior, still the default), stop, and
  advance, which plays the next playable result when the video finishes and
  continues across result pages.
- **TikTok end cards are detected, kept out of thumbnails, and skipped in
  playback.** A new TikTok Detection scan option recognizes the end card
  TikTok appends to downloaded videos and records where the actual content
  ends.
  - Thumbnails and extracted analysis frames for affected videos are
    regenerated to exclude the card, so grids stop showing black end cards.
  - During playback the trim end defaults to the detected content end, so the
    video loops before the card appears. A player toggle (a browser-wide
    preference, on by default) turns the skip off, and a trim end you set
    yourself always wins. The cut is marked on the timeline and the marker is
    draggable. In Chromium the player measures the file's true end
    frame-exactly with a quick probe, refining the cut shortly after load.
  - Clip exports cut the card off by default, and the server can produce
    outro-trimmed clips directly.
  - `outro_kind` and `content_end_ms` are exposed as item metadata in the API
    and PQL. Turning detection off makes both serve null everywhere at once -
    the escape hatch if a video is misdetected.
- **Pinboard mosaics can now be animated.** Exporting a board or selection
  that contains videos can produce an animated WebP, MP4, or WebM instead of
  a still: video pins play their trimmed segments in place (a playing pin
  starts from its trim start), shorter videos loop to fill the mosaic's
  duration, and MP4/WebM exports carry the videos' audio mixed together.
  Videos that are not playing contribute exactly the picture the board
  shows: a paused pin is frozen on the frame it is parked on, and a closed
  pin composites the very thumbnail it displays.
- **Pinboard image export now works on selections and single pins.**
  Selecting pins and exporting produces a mosaic of exactly those pins, with
  their arrangement preserved and the size presets meaning the output file's
  width. A single pin exports its cropped picture at source resolution - an
  uncropped image at original size downloads the exact original bytes, no
  re-encode. Video pins export their currently displayed frame at full video
  resolution. A new PNG option makes composites lossless, with transparent
  gaps and letterboxing instead of the dark page background.
- **Search results can scroll continuously instead of paging.** A toggle in
  the results header switches the grid to one continuous list of the entire
  result set: results load in windows around your position as you scroll, and
  the scrollbar jumps anywhere - including into not-yet-loaded territory -
  exactly. Switching modes keeps your place (the page you were on maps to the
  same position in the scroll, and back), the gallery browses across the
  whole result set, and the toggle can be saved as your default for new
  sessions.
- **Pinboards now know which database they belong to.** Boards record the
  database whose content they hold when created or saved, and the pinboard
  library (modal, sidebar, and the grid's Library tab) filters to the current
  database's boards by default - a toggle shows everything again. Boards from
  another database show a badge naming their owner, and opening one targets
  that database, so it no longer opens as a grid of broken images. A board
  whose items are all present in the current database counts as associated
  automatically, each board has a Databases editor for correcting the record
  by hand, and associated boards with missing files show how many of their
  items are actually present.
- **Transcoded videos and clips can be copied to the clipboard instead of
  downloaded.** The video download menus (the player's top-right split button
  and the pin context menu) gained a persistent "Copy, don't download" toggle,
  shown whenever copy-as-file is available. With it on, the download button
  copies the original, and every row — Original file, Web version, and the
  clip/re-encode rows — delivers the finished file to the clipboard through
  the same paths the share button already uses: the Server writes its own
  clipboard directly when you browse from the same machine (nothing is
  transferred — the file is already there), or an approved Panoptikon Desktop
  receives the bytes otherwise. The pasted file carries its proper name, not
  the cache's internal one.
- **You can now copy an indexed file itself to the clipboard, not just its
  path.** Gallery and pinboard items gained a share button whose primary action
  is Copy when Panoptikon can reach the file and Download when it cannot; the
  gallery also accepts Ctrl+C.
  - In the search grid and the gallery's filmstrip, each thumbnail's file
    actions collapse into one corner button remembering your last-used
    action; hovering it fans out a 2x2 cluster with Copy file, Download,
    Open file, and Show in folder (Copy appears only when Panoptikon can
    reach the file). Pin right-click menus carry matching Copy file and
    Download original rows.
  - When the browser and the Panoptikon Server run on the same computer, the
    Server writes the clipboard directly.
  - When they do not, an approved Panoptikon Desktop does it. If the file sits
    in a folder you already mapped for Relay, Desktop copies that local file
    and nothing is transferred. Otherwise the browser sends the file to Desktop,
    which keeps it in a size-capped share cache (default 5 GB, adjustable — with
    a Clear button — under Integration → Relay). A file larger than that limit
    falls back to a download instead.
  - Desktop's file-opening settings gained a third action, "Copy to Clipboard",
    with the same System default / executable / shell-command choices as Open
    File and Show in Folder. The Server has matching `clipboard_program`,
    `clipboard_args`, and `clipboard_command` keys in its `[open]` section. In a
    clipboard shell command the placeholders are quoted for you, so the command
    must not add quotes of its own.
  - On Linux the built-in copy uses `wl-copy` or `xclip` and offers the file as
    `text/uri-list`, which browsers, chat clients, Dolphin, Thunar and PCManFM
    accept. GNOME-family file managers (Nautilus, Nemo, Caja) only paste from
    their own clipboard flavour and will not accept it; a custom clipboard
    command is the way around that.
  - Endpoints paired with Relay before this release gained Copy File without
    re-approval, alongside the Open File and Show in Folder permissions they
    already had.
- **Desktop releases now bundle PDFium**, so PDF support works out of the box
  without a separately installed library.
- **macOS now has first-class Desktop development scripts.** Developers can run
  the isolated unpackaged app, build a dev app/DMG, and safely reset its local
  profile with shell equivalents of the existing Windows workflows.

### Changed

- **The scan page opens as a regular page instead of a full-screen drawer.**
  The scan & indexing button on the search page now navigates straight to
  the scan page, and the browser Back button returns to the search results
  exactly as they were. The drawer covered the entire page anyway while
  showing the same content, so nothing is lost.
- **HTML files are indexed only after they actually render.** HTML scanning
  finds a Chromium-family browser on its own - Chrome, Chromium, Brave, or
  Edge from PATH and their standard install locations (`jobs.html_renderer`
  still overrides) - and a new HTML file is indexed only once its first
  screenshot succeeds. A missing or failing browser now records an auditable
  scan failure instead of silently producing a metadata-only item, and
  installing a browser makes the blocked files eligible on the next scan
  without a restart. Already-indexed HTML items are not removed if the
  browser later becomes unavailable.
- **Panoptikon Desktop now stays out of the macOS Dock while running in the
  background.** Its Dock and application-switcher entry appears while a native
  setup, settings, Relay, or update window is visible, then disappears when the
  last such window closes. The menu-bar icon remains available throughout.
  Clicking a pinned Dock icon while the app runs in the background now
  performs the same Open action as the menu-bar icon - previously it did
  nothing.
- **Grid scrolling is far smoother, helped by thumbnails sized to the
  cell.** Each image gets thumbnails at 256, 512 and 1024 pixels
  (short side) and the grid loads the smallest one that is sharp at the
  current cell size and screen density, instead of one large thumbnail for
  every size. Very wide or tall images get a crop that matches how the cell
  shows them. The grid itself does far less work per cell - hover buttons
  are only created once a cell is hovered or focused, and loading
  placeholders are cheaper to draw - so fast scrolling, especially with
  small cells, stays fluid.
- **The gallery shows large images from a smaller copy more often.**
  Previously an image was only given a downscaled copy when its file was
  over 5 MiB and it was either wider or taller than 4096 pixels or over
  24 MiB, and the copy kept 4096 pixels on its long side - so a huge image
  in a small file was always loaded in full. Now a copy is made for any
  image over 4096 pixels on its short side, over 24 megapixels, or over a
  size that depends on the format (2 MiB for PNG-like formats, 4 MiB for
  JPEG, 5 MiB for animated images), and it is at most 2560 pixels on its
  short side, which loads and decodes far faster. Downloading, copying and
  opening the file still use the original. Large GIFs play in the gallery
  as a video loop. Transparent images now keep their transparency in these
  copies and in grid thumbnails - they were previously flattened, which
  could show black or garbage where the image was transparent.
- **Upgrading regenerates thumbnails once.** The first scans after
  upgrading create the new thumbnail sizes, loops and display copies for
  every existing item - one pass per library, not repeated afterwards. This
  takes a while on large libraries and increases the size of each
  database's thumbnail storage - depending on your library, expect it to
  grow substantially, potentially to around double its previous size.
- **The home page now always opens the search page.** The getting-started
  guide it used to show now appears in place of the results while the index
  is still empty, with steps matched to where you are: the full setup steps
  on a server, a pointer to the app's own setup in Panoptikon Desktop, and
  no scan links for users whose access policy cannot scan. The
  `home_redirect` client setting still overrides where `/` leads.
- The managed Python environment's bundled Node.js, which runs the web UI,
  moves from version 20 to 24.
- The first launch after upgrading migrates each database's schema (codec
  columns, outro metadata, database identity, thumbnail formats and
  transparency) and refreshes query-planner statistics; expect it to take
  somewhat longer than usual on large databases, once.

### Fixed

- **A UI server the gateway did not launch no longer renders pages against
  the wrong instance.** Server-side rendering in a hand-run `next start`
  (`[upstreams.ui] local = false` without `PANOPTIKON_API_URL` in its
  environment) fetched its data from a compiled-in default port, so a
  gateway on any other port showed another instance's result count and
  rows on first paint. The gateway now signs the loopback origin of the
  listener that served the page into the `x-panoptikon-policy` token, and
  the UI routes SSR calls there when the environment variable is unset
  (the variable still wins when set; only plain-http loopback origins are
  honored). Gateway-launched, Docker, Desktop and Nix deployments already
  set the variable and are unaffected.
- **Rotated photos and rotated phone videos are no longer indexed
  sideways.** Their width and height were recorded exactly the wrong way
  round: the scanner read the numbers stored in the file and ignored the
  rotation the file also carries, which every browser applies before
  painting. A portrait photo was filed as a landscape one. The visible
  cost was on pinboards, where mosaic and uniform layouts lay out cells
  from the indexed shape and so gave every rotated capture a cell of the
  wrong proportions, cropped to fit. Their stored thumbnails were sideways
  too - the original file was shown upright, its thumbnail on its side -
  and a composed export of a rotated PNG or WebP could fail outright.
  Newly scanned files are correct immediately. Existing libraries are
  corrected automatically over the next scans, as part of the same pass
  that already fills in other missing details, with no re-index and
  nothing to click; a rotated image's thumbnail is regenerated when its
  turn comes. Rotated videos need no new thumbnails - those were always
  upright, and it was only the recorded numbers that disagreed with them.
  Tagging, OCR and semantic search also see rotated photos upright now -
  previously the models were shown the un-rotated pixels (rotated videos
  were already shown upright), so tags and embeddings produced from now on
  describe the picture; results computed earlier are not recomputed, and
  simply improve whenever their models next run. An image used as a
  search-by-image query is oriented the same way, so a rotated photo finds
  its upright look-alikes.

- **Gallery keyboard shortcuts work again on tag-indexed databases.** The
  arrow keys, the player shortcuts (play/pause, mute, fullscreen, frame
  and speed steps, trim marks) and Ctrl+C in the gallery were silently
  dead whenever the database had tags - which is to say, almost always.
  The check that stands the shortcuts down while a menu or dialog is open
  was matching the tag autocomplete list, which is always present in the
  page even when closed, so every keypress was discarded. Arrow keys and
  the player shortcuts now also stay out of the way of controls that use
  them for their own purpose, such as the tab strips and the sliders in
  the sidebar.

- **Opening and closing the sidebar no longer stutters.** The Advanced
  Search Options panel used to animate its way in by tweening the results
  column's width, which re-laid-out and re-painted every visible result
  (and, with a pinboard shown, re-ran the whole board layout) on every
  frame of the animation — visible stutter in every view. The animation is
  gone: the panel, its content, and the results column now change together
  in a single layout step, in both directions — one clean swap instead of
  a choppy sequence. Pinboard items also no longer ease their width and
  height (position still animates), so any layout change on a large board
  — sidebar, maximize, layout verbs — costs one reflow instead of one per
  animation frame.
- **The search page no longer stutters on every action while a pinboard is
  shown.** With a many-pin board on screen, every URL-backed action on the
  search page — toggling the sidebar, switching grid tabs, changing pages,
  opening the gallery — froze the page for up to a second. The cause was the
  find-in-folder button mounted (invisibly, until hover) on every result
  cell, pin and filmstrip frame: each copy subscribed to the entire search
  query state, so any URL change re-rendered hundreds of hidden buttons.
  The machinery is now shared by one page-level owner and the buttons
  subscribe to nothing; with a 63-pin board, the main-thread cost of a
  sidebar toggle drops from ~0.7-1.0s to ~0.1-0.3s, and other actions
  improve by the same factor. Find-in-folder itself behaves exactly as
  before, hover-to-prefetch link included.
- **Continuous scanning now starts on databases without a same-named
  user-data database.** The background scanner assumed every index database
  had a user-data database of the same name and failed to start where none
  existed, logging "unable to open database" errors on every retry, forever.
  It now uses the configured default user-data database - the same one
  scheduled cron scans have always used.
- **Scroll browsing: the page bar under the open gallery now moves the
  gallery.** Clicking a page number (or its Previous/Next arrows) while the
  gallery was open in scroll browsing closed the gallery and dumped the view
  back into the grid. It now jumps the gallery to the first item of the
  chosen page — the same behaviour paged browsing has always had — with the
  position indicator following, and Back undoing the jump. Middle-clicking a
  page number opens the new tab the same way: gallery open at that page's
  first item.
- **Maximizing a pinboard now hides the search sidebar.** With the Advanced
  Search Options sidebar open, maximizing a board left the sidebar standing
  next to it, squeezing the board into the remaining width. The maximized
  board now takes the full window; the sidebar returns when the board is
  restored.
- **A public Docker instance no longer renders its pages with admin authority
  if the internal policy token ever fails.** Server-rendered pages call the API
  back through one of the container's own listeners. Which policy they act
  under is decided by a short-lived signed token, but a token that does not
  verify is ignored and the policy falls back to whichever listener the call
  arrived on — and that was always the private admin listener, because there
  was no way to point server rendering anywhere else. The Docker image now
  points it at the public listener, so the fallback is the restricted policy:
  a failure degrades a page instead of escalating it. Self-hosters with a
  single listener are unaffected. The new `[upstreams.ui] api_endpoint` key
  names the listener and defaults to the previous behaviour; existing
  installations keep their current config file, so change it by hand to pick
  this up.
- **Custom shell commands on Windows now keep the quotes you wrote.** A
  file-opening or folder-revealing command such as `mytool "{path}"` previously
  reached `cmd.exe` with escaped quotes and was then split on the spaces in the
  path, so it failed for any path containing a space. The command line is now
  passed through verbatim. Commands without quotes of their own are unaffected.
- **The Desktop startup splash now uses the correct dark-background logo.**
  Its white border and wordmark no longer depend on the embedded WebView's
  appearance reporting.
- **The Desktop setup wizard no longer gets stuck on the Schedule step.**
  Disabling automatic runs allows Continue immediately, and generated daily,
  hourly, or weekly schedules no longer wait for the next-run preview. Enabled
  custom cron expressions still require successful validation; invalid custom
  drafts are never saved when automatic runs are disabled.
- **Long notifications are now readable and copyable.** Toasts carrying long
  unbroken text (file names, encoder output) used to overflow past the
  toast's edge with no way to select the message. All toasts now wrap
  anything, titles included; error toasts additionally scroll when very
  long, stay up 30 seconds (hovering pauses the timer), and carry a Copy
  details button.
- **Checkbox toggles in pinboard menus no longer close the menu**, so settings
  like Seamless, Gravity, or Show Grid can be flipped in place.
- **Search pages no longer fetch their results twice on every load.** The
  server added database parameters to page requests that the browser's own
  URL did not carry, so the page rendered on the server never matched the
  one in the browser: every load logged a hydration error and threw away
  the results it had already fetched, fetching them again.
- **Saving scan settings no longer fails when the inference server is
  unreachable.** Every save checked every scheduled model against the
  inference server and failed with "Failed to validate inference external
  inputs" whenever it could not be reached. Only models newly added to the
  schedule are checked now.
- **Scan history shows each folder's own scan duration.** Folders are
  scanned one after another, but each one was recorded as starting when the
  whole scan started, so every folder's duration included all the folders
  before it.
- **Removing the last pin from a maximized pinboard now leaves the
  maximized view.** It used to leave a full-screen view with nothing on it
  and no control to get out; the maximize shortcut (Ctrl+Shift+M) likewise
  no longer does anything when there is no board to maximize.
- The bookmark group selector no longer collapses to a sliver next to its
  text field.
- Fixed scrolling in the Desktop configuration screens.

## [v0.1.8] - 2026-08-03

### Added

- **Files that fail processing are now recorded, skipped, and healed.**
  Previously a broken file failed again on every job and every rescan,
  forever, with nothing to show for it. Now:
  - Failures are classified (bad input, missing dependency, resource limit,
    or transient) and recorded per file and model. Persistently failing
    files are skipped on later runs after at most two attempts.
  - The scan page gained a failed-files card: browse recorded failures,
    hover for the full error text, click to copy file paths. Job logs count
    input errors separately from real job failures.
  - One bad file no longer poisons its whole batch: inference workers
    report per-item errors, and an implicated item is retried alone so the
    rest of the batch survives.
  - A job whose only failures are bad input files completes with a warning
    instead of reporting failure.
  - Images whose full decode fails are still indexed (searchable by name,
    path, and metadata, just without thumbnails) - only files whose basic
    metadata cannot be read are excluded, matching how broken videos and
    PDFs already behaved. Broken visuals are remembered, so rescans stop
    re-decoding the same broken files every time.
  - Failures caused by a missing dependency (for example no usable pdfium)
    heal automatically once the dependency is available, and upgrades can
    ship targeted retries so files that failed due to a now-fixed bug are
    re-attempted - never a blanket retry of everything.
  - AppleDouble sidecar files and HTML error pages saved with a media
    extension are identified by content when they fail, so they are
    skipped after a single attempt.
- **Search inside your pinboards.**
  - A new Library tab in the grid view runs your current search against
    your pinboards: it lists the boards containing matching images, ordered
    by where their best match ranks in the results, with match counts.
  - A new sidebar filter restricts search results by pinboard membership:
    pinned to any board, pinned to specific boards, or not pinned anywhere -
    that last one is made for finding matches you haven't curated yet.
  - PQL gained an `in_pinboard` filter (composable with NOT), and access
    policies gained a `pinboard_search` read capability gating the new
    endpoint.
- **Pinboard pins can be rotated, flipped, and bulk-edited.**
  - Rotate 90° left/right and flip horizontally/vertically, per pin or for
    a whole selection. Crops are preserved exactly: the content you framed
    stays framed, rotated along with the image.
  - Compress Left/Right/Up shrink letterboxed pins in the chosen direction,
    cascading so the spacing between pins is preserved.
  - New removal verbs: Remove Selected (also bound to the Delete key),
    Remove All but Selected, and Remove Items Below Viewport. No
    confirmation dialogs - a toast offers undo, and the browser Back button
    restores the board.
  - The selection toolbar moves below the selection when it would otherwise
    cover the controls of pins at the top edge.
- **Pinboard layout modes and export.**
  - A gravity toggle per board: turn off the automatic upward packing so
    pins stay exactly where you place them. On gravity-off boards, layout
    tools resolve any overlaps they would create by nudging pins downward
    instead of repacking the whole board.
  - A proportional layout mode that scales the entire arrangement with the
    window width, so a board composed at one size keeps its proportions at
    any other - instead of fixed-size cells reflowing.
  - Export a board as a single JPEG mosaic image, either seamless (gaps
    closed up) or reproducing the board's visible extent as arranged.
  - A per-board toggle to show resize handles on every edge and corner of
    each pin, not just the bottom-right (boards with gravity on omit the
    top handles, which cannot work under automatic packing).
  - Newly pinned items are placed row by row into the first free spot near
    the bottom of the board, instead of always starting a new row.
  - Pinboard preview images are sharper (the stored master doubled to
    2048px), and a Refresh Preview action re-renders a board's preview on
    demand.
- **The pinboard library sorts by activity.** Boards you recently opened
  float to the top, followed by a blend of how often and how recently each
  board is used; a toggle restores the old last-updated order. There is
  also a new "Open maximized in new tabs" option, and board links opened in
  new tabs get clean URLs instead of inheriting the whole search state.
- **New embedding models**: Meta's PE-Core-L14-336 and PE-Core-bigG-14-448,
  SigLIP2 B/16-384, and NVIDIA's llama-nemotron-embed-vl-1b (a
  visual-document retrieval model, strongest on screenshots and documents;
  registered for image embedding with plain text queries). Model
  descriptions now state the measured VRAM each model needs.
- **Support for older NVIDIA GPUs.** Models that hardcoded bf16 now
  negotiate their dtype from the GPU's actual capability at load time, so
  pre-Ampere cards get fp32 instead of crashes or garbage output (an
  explicit dtype in your config still wins). Whisper picks a compute type
  the device supports. Models with a hard hardware floor (dots.ocr needs
  compute capability 8.0) are marked unavailable in the scan UI with the
  reason, and refuse to start instead of failing mid-job - they stay
  selectable so Delete Data still works after a hardware downgrade. GPU
  out-of-memory during a batch is retried with halved batches; an item
  that cannot fit even alone fails alone, without sinking the job.
- The AMD inference stack moved to ROCm 7.2 multi-arch torch builds, with
  the worker HIP environment derived from the actual install and MIOpen
  auto-tuning enabled.
- **Nix packaging**: a Nix flake and NixOS module under `contrib/`,
  installable from release tags.
- The server logs the resolved inference accelerator (cpu/cuda/rocm) and
  detected GPUs at startup, and a new `panoptikon accelerator` subcommand
  prints the same report on demand.

### Changed

- **Vector quantization moved from binary to int8 and is now on by
  default.** The experimental binary quantization from v0.1.7 is retired:
  quant profiles now store int8 codes (about a quarter of full-precision
  size) whose results are nearly indistinguishable from exact search
  (identical top-10, top-100 overlap above 96% in evaluation) while being
  measurably faster - composed default searches ran 1.4-1.8x faster end to
  end on real databases. Because the ordering now matches exact search,
  semantic searches use the quantized path automatically whenever the
  default profile's coverage is ready, falling back to exact scoring
  otherwise. Existing configs are migrated on upgrade and the quant table
  is rebuilt automatically. The `k` argument on vector filters is
  deprecated and ignored, and its control was removed from the search UI.
- **Database maintenance now runs once per batch of jobs.** Checkpoints,
  ANALYZE, vacuum checks, and the tag recount used to run after every
  single job; now jobs report what they changed and maintenance runs when
  a database's queue empties, as a visible, cancellable Database
  Maintenance job. Models also stay loaded across consecutive jobs that
  use them, and cron schedules from multiple databases are merged so jobs
  sharing a model run back to back instead of reloading it per database.
  Cancel Selected gained a skip-maintenance option, and a new Database
  Maintenance card on the scan page runs maintenance on demand.
- **Tag autocomplete is ranked and fast.** Suggestions are ordered by how
  many results each tag would actually return, using a per-tag count kept
  up to date by post-job maintenance - one-letter queries on a database
  with 22 million tag rows went from ~600 ms to ~2 ms, and the suggestions
  are the most useful matches instead of an arbitrary sample. The top-tags
  API endpoint, previously unusable on any sizeable database (10+
  minutes), now answers in ~150 ms.
- **CLIP image embedding defaults to FP16**: about half the VRAM and ~6x
  the throughput, with retrieval quality verified unchanged.
- **Scans now skip hidden and macOS junk directories.** Directories whose
  name starts with `.`, and `__MACOSX` directories, are no longer descended
  into below a scan root (a root you explicitly add still scans even if its
  own name starts with a dot). Content previously indexed under such
  directories is retired like any other removed file.
- Composed semantic searches evaluate exact distances once, in a
  materialized subquery, instead of repeatedly inside the result sorter,
  and several prefix lookups (file hashes, tag namespaces, scan roots) now
  use indexes instead of scanning.

### Fixed

- **Runaway WAL growth during large jobs.** A 1.2M-item tagging job was
  reported growing the index write-ahead log to 33 GB, with writes slowing
  to minutes as it grew. The extraction driver held a single job-long read
  snapshot that no checkpoint could pass; it now drains its work queue in
  chunks. Additionally, the WAL is capped and truncated by a checkpoint
  after each job.
- **Slow searches after upgrading.** Database migrations that change the
  schema now refresh the query planner's statistics; previously an
  upgraded database could keep pathological query plans (minutes-long
  full-text searches) until the next maintenance run.
- **Corrupt audio no longer sinks embedding jobs.** An audio stream whose
  metadata lies about its duration could decode to gigabytes, crash the
  inference worker, and fail its job on every run. Audio embedding models
  now cap decode duration (they only consume the first seconds anyway),
  batches are admitted by payload size with a raised 2 GiB transfer cap,
  and a file that still exceeds the limits lands in the failed-files
  ledger while the job completes.
- **Pinboard editing gestures.** Cropping the lowest pin no longer shears
  the image out of the crop window mid-drag; drag and resize gestures
  freeze the board's scroll range so small movements are no longer
  amplified by the board scrolling underneath the pointer; releasing a
  shrink glides smoothly instead of snapping; dragging or growing a pin
  past the bottom edge auto-scrolls the board; and layout verbs invoked
  while crop mode is open no longer commit overlapping layouts.
- **Bookmark and pinboard saves are more robust under concurrent writes.**
  Two regressions from the Rust port were fixed: saves could fail
  instantly instead of waiting their turn when another write was in
  flight, and saving user data briefly write-locked the whole index.
- File-scan jobs configured with bookmark or pinboard filters now return a
  clear error explaining those filters cannot apply to file scans, instead
  of failing with an internal "no such table" error.
- Tag autocomplete treats `_` and `%` in the typed query literally instead
  of as wildcards.
- Configured pdfium, HTML-renderer, and font paths that fail to resolve
  are reported with a warning at startup instead of being silently
  ignored.

## [v0.1.7] - 2026-07-21

### Added

- **Search results are now cached.** The server keeps recent search results in
  memory, so revisiting a page, refreshing, or re-running a query answers
  instantly instead of re-executing it. Semantic search benefits most: the
  scan over your embeddings is paid once per query instead of once per page,
  and the UI now also has the server prefetch rows beyond the current page, so
  the next pages of a semantic search open instantly too.
  - Never stale: every write to a database invalidates its cached entries, so
    a cached answer is always identical to re-running the query.
  - Changing the page size or offset still hits the cache: rows are cached as
    contiguous spans, not exact pages.
  - Enabled by default with a 128 MB budget (`[search] cache_size_mb`; `0`
    disables). Desktop settings gained cache controls: the budget (applied
    live, no restart), usage and hit-rate stats, a clear button, and a disable
    toggle - use that one if you edit your databases outside Panoptikon, since
    the cache can't see those writes.
- **Random ordering is now stable and pageable.** Randomly ordered searches
  accept a `seed`: the same seed always produces the same shuffle, so pages no
  longer repeat or skip items, and refreshing, navigating back, or sharing a
  link reproduces exactly what you saw. Omitting the seed keeps the old
  fresh-shuffle-per-request behavior, and the response reports the seed used
  so clients can keep paging through the same shuffle.
- **Vector quantization (experimental).** Panoptikon can maintain compact
  binary copies of your embeddings (about 3% of their size) and use them for a
  fast first pass in semantic search, re-scoring the best candidates against
  the full-precision vectors so the results you see keep their exact ordering.
  Quant profiles are declared in the index database's `config.toml`, are built
  and kept up to date automatically (builds are resumable, and new embeddings
  are quantized as they are written), and can be managed from a new Vector
  Quantization card on the scan page. The vector search filters gained
  `index`, `variant`, and `k` arguments, with matching selectors in the search
  UI. So far the fast path only wins on the default combined-search query
  shape (up to ~3x there) and loses elsewhere, so no search uses quants unless
  you explicitly select a profile.
- **Desktop shows the address of the Search UI.** The setup wizard's last step
  and the Local Server section of Desktop settings now show the address Search
  is reachable at, with a copy button - so there is a way in even when asking
  the operating system to open a browser fails.

### Changed

- **Rescans of image-heavy libraries are much faster.** Whether an image needs
  a stored thumbnail is now decided from its already-indexed dimensions.
  Previously, every image small enough to be displayed as-is was fully decoded
  again on every rescan, only to conclude there was nothing to do.
- The scan page's per-model extracted-data counts are answered by a new
  database index instead of scanning the whole data table, so they load
  quickly and no longer tax large databases on every refresh.
- The search UI no longer runs searches in the background while the pinboard
  is maximized.

### Fixed

- **Continuous scanning no longer goes silently dead when file watching
  fails.** When the OS file watcher cannot start (typically inotify limits on
  large directory trees on Linux), Panoptikon now falls back to checking for
  changes every 60 seconds and says so in the scan page's status, instead of
  reporting a healthy watcher that watches nothing. Also fixed a Linux bug
  where the watcher re-triggered itself in a tight loop, pinning a CPU core.
- **Linux Desktop (AppImage): opening things in the browser or a file manager
  works again.** Every open-in-browser, open-file, and show-in-folder action
  across Desktop did nothing on Linux: programs it launched inherited library
  paths pointing into the AppImage's transient mount and died on startup, and
  the failure was swallowed rather than reported. Desktop now hands its
  children the host environment and says what went wrong when no launcher
  works.
- Changing the results-per-page setting no longer throws you back to the first
  page - the result you were looking at stays in view.

## [v0.1.6] - 2026-07-19

### Added

- **Pinboard layout control.** Pinboards grew a full layout-editing toolkit:
  - Select multiple pins (click, marquee, Ctrl-A) and act on the selection
    through a floating toolbar of layout verbs: send to a region, shuffle,
    center, auto-layout, crop toggle, and Clear Board.
  - Per-pin position and size locks, honored by every layout verb - locked
    pins stay put while the rest of the board reflows around them.
  - Hole targeting: carve a hole in the layout and send pins into it, with
    sticky carry and shift-drag placement.
  - An auto-layout toggle directly on the Pinboard tab, and the fullscreen
    board view gained a hover-reveal toolbar.
  - Copy a pin's file path from its context menu.
- **Pinboard tab in search results.** The grid view now has a Pinboard tab
  next to Results, so you can switch between a board and your search results
  without opening the gallery view.
- **Better new-board defaults.** New pinboards start with auto-layout and
  auto-crop enabled; manually dragging or resizing a pin switches auto-layout
  off for that board (a toast tells you when it happens). Board settings are
  now saved with the board, and saving them never creates a new board
  version.
- The page-size slider is now logarithmic and goes up to 10,000 results per
  page.

### Changed

- **Search-result image loading is much faster**, especially on large grids:
  - Thumbnails and files are served with proper HTTP caching (ETag/304
    revalidation, immutable caching for content-addressed thumbnail URLs),
    so re-scrolling or re-running a search no longer re-downloads images.
  - The gateway now pools read-only database connections instead of opening
    a fresh SQLite connection for every request.
  - Bookmark status is delivered inside search responses; the grid no longer
    issues one bookmark request per visible cell.
  - File-existence checks against slow network shares are bounded by a
    timeout instead of stalling requests.
- UI stack modernized: React 19.2, Next.js 16, Tailwind CSS 4.
- Server storage stack upgraded: sqlx 0.9 with bundled SQLite 3.51.3 and
  sqlite-vec 0.1.9.

### Fixed

- **Linux Desktop (AppImage): inference setup no longer fails.** The AppImage
  runtime's `PYTHONHOME`/`PYTHONPATH` environment leaked into the bundled
  server and its Python inference workers, breaking the managed Python
  environment. Desktop and the server now scrub these variables before
  spawning Python.
- A malformed line in a `.env` file no longer prevents startup - invalid
  lines are now skipped.
- The Desktop update window header now shows the actual Panoptikon logo.

## [v0.1.5] - 2026-07-16

### Added

- **Panoptikon Desktop (experimental)** - the first release of a new desktop
  distribution for Windows (x86-64), Linux (x86-64), and macOS (Apple
  Silicon). Desktop wraps the full Panoptikon Server in a tray application:
  download one installer, run it, and Panoptikon is set up and managed for
  you - no terminal, no manual configuration files. Search still opens in
  your default browser; the desktop windows are used for setup and control
  surfaces only.
  - A guided first-run setup wizard: pick the folders you want indexed,
    choose what to extract, and start your first scan.
  - Desktop settings windows for what previously required editing TOML by
    hand: server configuration (edited losslessly, your comments and
    formatting survive), ports, file-opening behavior, and starting
    Panoptikon automatically at login.
  - **Relay** is now built into Desktop, superseding the separate
    `panoptikon-relay` project: pair Desktop with a remote Panoptikon
    instance to open files and reveal them in your local file manager
    directly from the remote search UI.
  - A comprehensive update experience with persistent update awareness,
    curated release notes, reminders, and safer installation. Desktop, its
    control UI, Relay, and the bundled Server update as one signed unit.
  - Note: installers are not yet Authenticode- or Developer-ID-signed.
    Windows shows an unknown-publisher warning and macOS requires the
    standard Gatekeeper right-click-open approval on first launch.
- Inference model registries can now declare **external inputs** (API keys
  and similar deployment values) explicitly, with labels and descriptions.
  Desktop surfaces them in its configuration UI, and newly spawned inference
  workers pick up changed values without a server restart.

### Changed
- Routine policy and proxy request log lines were downgraded from INFO to
  DEBUG, making the default server logs substantially quieter.
