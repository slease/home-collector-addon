# Home collector (Home Assistant add-on)

A Home Assistant add-on for one family's home site, theleases.org. It reads Home Assistant only, through the Supervisor's proxy
to Core's REST API (`homeassistant_api: true`, nothing else: no Supervisor API, no host network, no ports, no shares), and posts
the entities its options name, as fixed kinds, to the site's collector link. It is published here so that Home Assistant can
install and update it from the Add-on Store. It is of no use without a link from that site.

This repository is written by a workflow from the site's own private repository; changes made here are overwritten.

## Install

1. Settings > Add-ons > Add-on Store > the three dots > **Repositories**, add
   `https://github.com/slease/home-collector-addon`, and close the dialog.
2. Find **Home collector** in the store, open it and press **Install**. It builds on the machine, so the first install takes a few
   minutes.
3. On its Configuration tab paste the site's collector link into `push_url` (Site Status, Home collector card, **Make a link**),
   fill in the options below that apply, and save.
4. On its Info tab turn on **Start on boot**, **Watchdog** and **Auto update**, then press **Start**.
5. The Log tab's first line says `version ...`. Site Status's Home collector line ends with the same version within a minute.

## Updates

Home Assistant checks this repository every few hours and, with **Auto update** on, installs a new version once it is a day old.
To take one at once: Add-on Store > the three dots > **Check for updates**, then **Update** on the add-on. Site Status says when
the house runs an older add-on than the site expects, and sends one quiet Phone Alert if it is still behind an hour later.

## Moving from a local copy

An add-on installed from a copied `/addons/home-collector` folder ("Local add-ons") and this one are two different add-ons to
Home Assistant (the store adds a prefix to the slug), so the move is one by hand. There is no need to update the local copy first:

1. Open the local Home collector's Configuration tab, choose **Edit in YAML** from the three dots, and copy everything to a
   safe place (it holds the collector link and service keys: a password manager, not a note).
2. Uninstall the local Home collector. Its saved job state (`/data`) does not carry over: the jobs start fresh and the site keeps
   each record once, so nothing is counted twice.
3. Install from this repository as above, open Configuration, **Edit in YAML**, paste the options back and save.
4. Turn on **Auto update** and start it. The `/addons/home-collector` folder can then be deleted.

## Options

| Option | Default | What it does |
| --- | --- | --- |
| `push_url` | blank | The site's collector link. Only that site is ever posted to. |
| `poll_seconds` | 15 | How often Home Assistant is read, 5 to 300. A heartbeat goes every 5 minutes. |
| `entities` | none | Entities to send, each with a kind: door, sensor, presence, battery, device_online, media, nas, ups, router_client, light, printer, lock, camera, alarm, garage or appliance, or led_controller (a light controller's template sensor, sent with its agreed attributes for the Trim Lights page), or camera_text (a text helper holding one sentence about what a camera saw, such as `8:56 PM: A person is at the door.`; it needs its time in front, and a line with a name, a long number or a plate stays in the house). The site takes lock, camera, camera_text, alarm and garage only when its owner allows them. |
| `all_lights` | true | Every `light.*` entity, on or off with its brightness and area. Light groups are skipped. |
| `all_appliances` | true | Every appliance status entity (washer, dryer, oven and the like), at most 30. |
| `all_power`, `power_exclude`, `power_estimated`, `power_measured` | true, none | Every power and energy sensor as 5-minute buckets; words that skip a sensor or mark its watts estimated or measured. |
| `powerwall_*` | blank | Only when the Log tab says a battery gateway reading is ambiguous: its sensor's entity id. |
| `all_router_clients` | true | The router's client list every 15 minutes. |
| `lan_prefix` | blank | The house LAN's first three parts, such as `10.0.0`, a private range (10, 172.16 to 172.31, 192.168). A client's address is sent only inside it; blank sends none. |
| `all_motion` | true | Motion and occupancy sensors and motion timers. |
| `detections` | none | Camera detection sensors (a `binary_sensor` each), with a camera and zone name typed here, a label (person, car, package or doorbell) and whether it is at the door. Only on and off times leave; the site takes them only when its owner allows cameras. Listed sensors are not sent as motion. |
| `radarr_*`, `sonarr_*`, `plex_url`, `plex_token` | blank | Local media services. Radarr and Sonarr act only on what the household asks for or schedules on the site; a show's seasons are only ever turned on. `sonarr_profile` and `sonarr_root` pick the quality profile and folder for a new show; blank uses what most shows use. Keys stay on this machine and are never sent. |
| `bookshelf_url`, `bookshelf_key`, `bookshelf_profile`, `bookshelf_metadata_profile`, `bookshelf_root` | blank, blank, 1, 1, /books | Bookshelf (a Readarr fork): its books, authors, queue and lists hourly, read only; its book search when the site's owner asks; and the owner's own adds with that profile, metadata profile and root. Never a delete. The key stays on this machine. |
| `sab_url`, `sab_key`, `sab_books_category`, `sab_books_root`, `books_drop_dir` | blank | The site's own book downloads, through SABnzbd: its address on the house network, its full API key, a category used for nothing else, that category's folder as SABnzbd names it, and the same folder under Home Assistant's media folder. All five, or it is off. It adds the download files the site hands it, reads the queue and history, sends the finished EPUB to the site, and removes only its own failed or unfinished jobs, never a finished one. The key goes only to that address. |
| `poster_player` | blank | A media player for the site's poster screen. |
| `pc_room_pc_lights`, `pc_room_lights`, `pc_room_look`, `pc_room_idle`, `pc_room_idle_minutes`, `pc_room_dimmed`, `pc_room_last_active`, `pc_room_script` | none, blank | One room's lights and its PC's lights, for the site's page of that room: `light.*` entities, the PC's look (an `input_select`), its idle dimming (an `input_boolean` and an `input_number`), whether it is dimmed (an `input_boolean`), when it was last used (a `sensor`) and the one `script` that carries out every change. The page can reach these and nothing else; any other type, such as a lock or a cover, turns the room off with a Log line. |
| `plex_account_id` | blank | The owner's Plex account id, for music plays and album covers. |
| `music_library` | true | The Plex music library, daily. Needs `plex_url` and `plex_token`. |
| `plex_ratings` | true | Each person's stars from the site's Movie Log go to their own Plex rating, one way: the owner's own directly, and a Plex Home member's through the Home switch (their token used once and never kept). A Home member with a PIN is not rated. Needs `push_url`, `plex_url` and `plex_token`. |
| `music_stars` | true | Hearts and album stars, both ways between the site and each person's own Plex, through the same Home switch. A read sends only Plex item numbers, stars and the time each was set. `false` turns it off. |
| `plex_check` | true | Once: lists the Plex Home users and which have a PIN, and rates one unrated movie on the owner's account and clears it again, in the Log only. Needs `plex_url` and `plex_token`. |
| `wake_up`, `wake_stage`, `wake_active`, `wake_log` | true, blank | A wake-up routine's helpers: its stage (an `input_text`), whether it runs (an `input_boolean`) and when its log line changed (an `input_text`, optional; never its words). Blank stage or active turns it off. |

## What leaves the house

Only what the options name, in fixed shapes the site checks (anything else is refused whole): states or numbers, friendly names,
units and times. Never a Home Assistant token, a service key, the collector link, a camera image or a file path. Python 3's
standard library only.
