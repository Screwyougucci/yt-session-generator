import asyncio
import dataclasses
import gzip
import json
import logging
import os
import time
from dataclasses import dataclass
from tempfile import mkdtemp
from typing import Optional

import zendriver as zd

logger = logging.getLogger("extractor")
logger.setLevel(logging.INFO)

PLAYER_URL_FRAGMENT = "/youtubei/v1/player"
# Navigate to the canonical watch page rather than opening /embed directly.
# A top-level watch navigation supplies YouTube's expected browser context and
# avoids Error 153 ("missing HTTP Referer or equivalent identification").
WATCH_URL = "https://www.youtube.com/watch?v=jNQXAC9IVRw"
MIN_PO_TOKEN_LENGTH = 160


@dataclass(frozen=True)
class TokenInfo:
    updated: int
    potoken: str
    visitor_data: str

    def to_dict(self) -> dict[str, int | str]:
        return dataclasses.asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict())


class PotokenExtractor:
    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        update_interval: float = 3600,
        browser_path: str = "/usr/bin/chromium",
    ) -> None:
        self.update_interval = update_interval
        self.browser_path = browser_path
        self.profile_path = mkdtemp(prefix="gc-video-potoken-")
        self._loop = loop
        self._token_info: Optional[TokenInfo] = None
        self._ongoing_update = asyncio.Lock()
        self._extraction_done = asyncio.Event()
        self._update_requested = asyncio.Event()
        self._active_tab: Optional[zd.Tab] = None
        self._last_attempt: Optional[int] = None
        self._last_success: Optional[int] = None
        self._last_error: Optional[str] = None
        self._network_requests_seen = 0
        self._recent_network_paths: list[str] = []
        self._last_page_diagnostic: Optional[str] = None
        self._last_player_state: Optional[str] = None
        self._last_player_request_meta: Optional[str] = None
        self._player_requests_seen = 0
        self._player_post_requests_seen = 0
        self._invalid_payloads_seen = 0
        self._last_player_response_status: Optional[int] = None

    def get(self) -> Optional[TokenInfo]:
        return self._token_info

    def status(self) -> dict[str, object]:
        return {
            "status": "ok",
            "token_ready": self._token_info is not None,
            "last_attempt": self._last_attempt,
            "last_success": self._last_success,
            "last_error": self._last_error,
            "network_requests_seen": self._network_requests_seen,
            "recent_network_paths": self._recent_network_paths[-15:],
            "last_page_diagnostic": self._last_page_diagnostic,
            "last_player_state": self._last_player_state,
            "last_player_request_meta": self._last_player_request_meta,
            "player_requests_seen": self._player_requests_seen,
            "player_post_requests_seen": self._player_post_requests_seen,
            "invalid_payloads_seen": self._invalid_payloads_seen,
            "last_player_response_status": self._last_player_response_status,
        }

    async def run_once(self) -> Optional[TokenInfo]:
        await self._update()
        return self.get()

    async def run(self) -> None:
        await self._update()
        while True:
            try:
                await asyncio.wait_for(
                    self._update_requested.wait(),
                    timeout=self.update_interval,
                )
                logger.info("immediate token refresh requested")
            except asyncio.TimeoutError:
                logger.info("scheduled token refresh starting")
            await self._update()
            self._update_requested.clear()

    def request_update(self) -> bool:
        """Queue an immediate refresh unless one is already running or queued."""
        if self._ongoing_update.locked() or self._update_requested.is_set():
            return False
        self._loop.call_soon_threadsafe(self._update_requested.set)
        return True

    @staticmethod
    def _parse_token_payload(
        post_data: Optional[str],
    ) -> tuple[Optional[TokenInfo], str]:
        if not post_data:
            return None, "missing_post_data"

        try:
            payload = json.loads(post_data)
        except TypeError:
            return None, f"invalid_json_type:{type(post_data).__name__}"
        except json.JSONDecodeError as exc:
            # YouTube may prefix JSON with the standard XSSI guard.
            if isinstance(post_data, str) and post_data.startswith(")]}'"):
                try:
                    payload = json.loads(post_data[4:].lstrip("\\n\\r\\t "))
                except json.JSONDecodeError as guarded_exc:
                    return None, f"invalid_json_at:{guarded_exc.pos}_length:{len(post_data)}"
            else:
                prefix = post_data.lstrip()[:1] if isinstance(post_data, str) else ""
                prefix_code = ord(prefix) if prefix else 0
                return None, f"invalid_json_at:{exc.pos}_length:{len(post_data)}_first_char:{prefix_code}"

        if not isinstance(payload, dict):
            return None, "invalid_payload_type"

        context = payload.get("context")
        client = context.get("client") if isinstance(context, dict) else None
        dimensions = payload.get("serviceIntegrityDimensions")

        visitor_data = (
            client.get("visitorData") if isinstance(client, dict) else None
        )
        potoken = (
            dimensions.get("poToken") if isinstance(dimensions, dict) else None
        )

        if not isinstance(visitor_data, str) or not visitor_data.strip():
            return None, "visitor_data_missing"
        if not isinstance(potoken, str) or not potoken.strip():
            return None, "po_token_missing"

        if len(potoken) < MIN_PO_TOKEN_LENGTH:
            logger.warning(
                "poToken is shorter than Cobalt's recommended 160 characters"
            )

        return (
            TokenInfo(
                updated=int(time.time()),
                potoken=potoken,
                visitor_data=visitor_data,
            ),
            "ok",
        )

    async def _update(self) -> None:
        self._last_attempt = int(time.time())
        self._last_error = None
        self._network_requests_seen = 0
        self._recent_network_paths.clear()
        self._last_page_diagnostic = None
        self._last_player_state = None
        self._last_player_request_meta = None
        self._player_requests_seen = 0
        self._player_post_requests_seen = 0
        self._invalid_payloads_seen = 0
        self._last_player_response_status = None

        try:
            await asyncio.wait_for(self._perform_update(), timeout=180)
        except asyncio.TimeoutError:
            self._last_error = "browser_update_hard_timeout"
            logger.error(
                "token refresh failed: browser update exceeded 180 seconds"
            )
        except Exception as exc:
            self._last_error = f"browser_update_failed:{type(exc).__name__}"
            logger.exception("token refresh failed during browser operation")

    async def _perform_update(self) -> None:
        if self._ongoing_update.locked():
            logger.info("token refresh skipped: another refresh is running")
            return

        async with self._ongoing_update:
            browser: Optional[zd.Browser] = None
            self._extraction_done.clear()
            self._active_tab = None
            logger.info("token refresh started")

            try:
                logger.info("starting Chromium")
                # Railway and CI containers do not provide a physical display.
                # Use Chromium's native headless mode instead of binding it to
                # a Wayland compositor that may not have a usable output.
                browser = await zd.start(
                    headless=True,
                    sandbox=False,
                    browser_executable_path=self.browser_path or None,
                    user_data_dir=self.profile_path,
                    browser_args=[
                        "--disable-dev-shm-usage",
                        "--disable-notifications",
                        "--disable-popup-blocking",
                        "--disable-session-crashed-bubble",
                        "--disable-features=IsolateOrigins,site-per-process",
                        "--disable-search-engine-choice-screen",
                        "--disable-renderer-backgrounding",
                        "--disable-backgrounding-occluded-windows",
                        "--disable-breakpad",
                        "--disable-infobars",
                        "--password-store=basic",
                        "--no-pings",
                        "--homepage=about:blank",
                        "--no-service-autorun",
                        "--no-first-run",
                        "--disable-fre",
                        "--no-default-browser-check",
                    ],
                )
                logger.info("Chromium started")

                tab = browser.main_tab
                self._active_tab = tab

                # CDP does not deliver Network events until Network.enable is sent.
                await tab.send(
                    zd.cdp.network.enable(max_post_data_size=1024 * 1024)
                )
                tab.add_handler(
                    zd.cdp.network.RequestWillBeSent,
                    self._send_handler,
                )
                tab.add_handler(
                    zd.cdp.network.ResponseReceived,
                    self._response_handler,
                )
                logger.info("CDP Network domain enabled; capture listeners ready")

                logger.info("opening YouTube watch page")
                await tab.get(WATCH_URL)

                # Navigation can return while YouTube is still building the
                # watch-page DOM. Wait for the actual player rather than
                # attempting selectors against an empty loading document.
                player_ready = False
                for _ in range(30):
                    try:
                        player_ready = bool(
                            await tab.evaluate(
                                "!!document.querySelector('#movie_player')"
                            )
                        )
                    except Exception:
                        player_ready = False
                    if player_ready:
                        break
                    await asyncio.sleep(1)

                logger.info(
                    "YouTube watch-page player DOM ready: %s", player_ready
                )
                try:
                    self._last_page_diagnostic = await tab.evaluate(
                        "JSON.stringify({url:location.origin+location.pathname,title:document.title,readyState:document.readyState,"
                        "bodyText:(document.body?.innerText||'').slice(0,500),"
                        "playerExists:!!document.querySelector('#movie_player'),"
                        "playButtonExists:!!document.querySelector('#movie_player .ytp-large-play-button'),"
                        "videoExists:!!document.querySelector('video')})"
                    )
                    logger.info("YouTube watch-page diagnostic: %s", self._last_page_diagnostic)
                except Exception as exc:
                    self._last_page_diagnostic = f"page_diagnostic_failed:{type(exc).__name__}"
                    logger.warning("Could not inspect YouTube watch page: %s", type(exc).__name__)

                player_clicked = await self._click_on_player(tab)
                if not player_clicked:
                    self._last_error = "youtube_player_not_found_or_not_clickable"
                    logger.warning(
                        "YouTube player did not expose a clickable play control"
                    )
                    return

                logger.info("YouTube play control clicked; waiting for player POST")
                try:
                    # Some headless sessions expose the play control but do not
                    # start playback from the initial click alone. Invoke the
                    # player's own API as a second, explicit play attempt.
                    self._last_player_state = await tab.evaluate(
                        "(() => { const p=document.querySelector('#movie_player');"
                        "const v=document.querySelector('video');"
                        "const id=new URLSearchParams(location.search).get('v')||'jNQXAC9IVRw';"
                        "let loadVideoMethod=typeof p?.loadVideoById;"
                        "try { p?.loadVideoById?.(id); } catch(e) {}"
                        "try { p?.playVideo?.(); } catch(e) {}"
                        "let playPromise=null; try { playPromise=v?.play?.(); } catch(e) {}"
                        "return JSON.stringify({videoIdPresent:!!new URLSearchParams(location.search).get('v'),"
                        "loadVideoMethod,videoReadyState:v?.readyState??null,videoPaused:v?.paused??null,"
                        "videoSrcPresent:!!(v?.currentSrc||v?.src),videoError:v?.error?.code??null,"
                        "playerState:p?.getPlayerState?.()??null,playerClass:p?.className??null,"
                        "playerError:document.querySelector('.ytp-error')?.innerText??null,"
                        "playButtonLabel:document.querySelector('#movie_player .ytp-large-play-button')?.getAttribute('aria-label')??null});"
                        "})()"
                    )
                    logger.warning("YouTube player state after play attempt: %s", self._last_player_state)
                except Exception as exc:
                    self._last_player_state = f"player_state_failed:{type(exc).__name__}"
                    logger.warning("Could not inspect player state: %s", type(exc).__name__)
                captured = await self._wait_for_handler(timeout=45)
                if not captured and self._last_error is None:
                    self._last_error = "player_post_not_captured"
            finally:
                self._active_tab = None
                if browser is not None:
                    try:
                        await browser.stop()
                        logger.info("Chromium stopped")
                    except Exception:
                        logger.exception("error while stopping Chromium")

    @staticmethod
    async def _click_on_player(tab: zd.Tab) -> bool:
        selectors = (
            "#movie_player .ytp-large-play-button",
            "#movie_player .ytp-play-button",
            "#movie_player",
        )
        for selector in selectors:
            try:
                player = await tab.select(selector, 12)
                await player.click()
                logger.info("clicked YouTube player control: %s", selector)
                return True
            except asyncio.TimeoutError:
                continue
            except Exception as exc:
                logger.debug(
                    "player selector %s unavailable: %s",
                    selector,
                    type(exc).__name__,
                )
        return False

    async def _wait_for_handler(self, timeout: float) -> bool:
        try:
            await asyncio.wait_for(self._extraction_done.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning(
                "player token capture timed out: player_requests=%d "
                "player_post_requests=%d invalid_payloads=%d",
                self._player_requests_seen,
                self._player_post_requests_seen,
                self._invalid_payloads_seen,
            )
            return False

        logger.info("token capture and validation completed")
        return True

    def _send_handler(
        self,
        event: zd.cdp.network.RequestWillBeSent,
    ) -> None:
        # Zendriver awaits async event handlers inside its websocket listener.
        # Schedule the CDP body lookup separately so that listener remains free
        # to receive the response to get_request_post_data().
        request = event.request
        self._network_requests_seen += 1
        # Do not retain query strings: they may contain short-lived credentials.
        safe_path = request.url.split("?", 1)[0]
        self._recent_network_paths.append(safe_path)
        self._recent_network_paths = self._recent_network_paths[-15:]

        if PLAYER_URL_FRAGMENT not in request.url:
            return

        self._player_requests_seen += 1
        if request.method != "POST":
            return

        headers = getattr(request, "headers", {}) or {}
        raw_post_data = getattr(request, "post_data", None)
        raw_preview = raw_post_data if isinstance(raw_post_data, str) else ""
        self._last_player_request_meta = json.dumps({
            "content_type": headers.get("content-type") or headers.get("Content-Type"),
            "content_encoding": headers.get("content-encoding") or headers.get("Content-Encoding"),
            "has_post_data": getattr(request, "has_post_data", None),
            "post_data_type": type(raw_post_data).__name__,
            "post_data_length": len(raw_preview),
            "post_data_prefix_codes": [ord(ch) for ch in raw_preview[:8]],
        })
        self._player_post_requests_seen += 1
        self._loop.create_task(self._process_player_request(event))

    async def _process_player_request(
        self,
        event: zd.cdp.network.RequestWillBeSent,
    ) -> None:
        try:
            request = event.request
            post_data = getattr(request, "post_data", None)

            # Some Chromium/CDP versions omit postData from RequestWillBeSent.
            # This runs outside the event listener so its CDP response can be read.
            if not post_data and self._active_tab is not None:
                try:
                    post_data_result = await self._active_tab.send(
                        zd.cdp.network.get_request_post_data(event.request_id)
                    )
                    # CDP returns a typed GetRequestPostData result, not the
                    # raw string. Normalize both camelCase and snake_case
                    # generated-client variants before JSON parsing.
                    post_data = getattr(
                        post_data_result,
                        "post_data",
                        getattr(post_data_result, "postData", post_data_result),
                    )
                except Exception as exc:
                    logger.warning(
                        "player POST was observed but its body could not be read: %s",
                        type(exc).__name__,
                    )

            request_headers = getattr(request, "headers", {}) or {}
            content_encoding = (
                request_headers.get("content-encoding")
                or request_headers.get("Content-Encoding")
                or ""
            ).lower()
            if content_encoding == "gzip" and post_data:
                try:
                    compressed_body = (
                        post_data if isinstance(post_data, bytes)
                        else post_data.encode("latin-1")
                    )
                    post_data = gzip.decompress(compressed_body).decode("utf-8")
                except (OSError, UnicodeEncodeError, UnicodeDecodeError) as exc:
                    logger.warning(
                        "could not decompress gzip player POST body: %s",
                        type(exc).__name__,
                    )
                    post_data = None
            elif isinstance(post_data, bytes):
                post_data = post_data.decode("utf-8", errors="replace")
            if not isinstance(post_data, str):
                logger.warning(
                    "player POST body has unexpected type: %s",
                    type(post_data).__name__,
                )
                post_data = None

            token_info, reason = self._parse_token_payload(post_data)
            if token_info is None:
                self._invalid_payloads_seen += 1
                self._last_error = f"player_payload_rejected:{reason}"
                logger.warning(
                    "player POST did not contain a valid token: %s",
                    reason,
                )
                return

            self._token_info = token_info
            self._last_success = token_info.updated
            self._last_error = None
            # Never log poToken or visitor_data values.
            logger.info(
                "token captured and validated (poToken_length=%d visitor_data_length=%d)",
                len(token_info.potoken),
                len(token_info.visitor_data),
            )
            self._extraction_done.set()
        except Exception as exc:
            self._last_error = f"player_request_processing_failed:{type(exc).__name__}"
            logger.exception("failed processing captured YouTube player request")

    async def _response_handler(
        self,
        event: zd.cdp.network.ResponseReceived,
    ) -> None:
        if PLAYER_URL_FRAGMENT not in event.response.url:
            return

        self._last_player_response_status = int(event.response.status)
        logger.info(
            "YouTube player endpoint responded with HTTP %d",
            self._last_player_response_status,
        )
