# htln-clnt

The one repo for the htln client across all ports and platforms.

Hotline 2.0 is the community that never lets Hotline die. htln is the
server, the code, and the infrastructure. This repo holds the client side:
the web client lives here, and desktop and mobile ports will land here as
they are built.

## Web client

The web client is static files only: HTML, JavaScript, CSS, and images.
Serve this directory with any static file server and open index.html.
A browser cannot open raw TCP or UDP, so the client talks to a Hotline
server through a WebSocket relay, or through the proxy relay for servers
that have no relay of their own.

Live at https://hl.htln.fyi/chat/.

## Contents

- `index.html`: the web client page.
- `h.png`, `kdx.png`: header images.
- `fonts/`: the Geneva 9 webfont used by the classic skin.

## Status

The files above are the live versions served at hl.htln.fyi. Three more
live files are still to land here by a bulk upload, because they are too
large to push through the Contents API from this environment: `app.js`
(the web client code), `ik0ns.csv` (searchable index for the icon
archive), and `about-hotline.png`. The icon archive (`icons/`, 6,520
files) lands the same way.

## Credits

- Hotline 2.0 and htln by Joshua Shear, Shear LLC.
- Geneva 9 font by Kelsey Higham, licensed under the SIL Open Font
  License 1.1, see `fonts/LICENSE.txt`.
- Icon archive from the HLWiki community icon archive
  (https://hlwiki.com/ik0ns).
- The Hotline protocol comes from Hotline Communications and Hotsprings,
  released as OpenLine under the GPL.
