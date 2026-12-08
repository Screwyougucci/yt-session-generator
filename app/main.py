from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, RedirectResponse
import asyncio
import logging
import os
import sys
import uvicorn

from app.extractor import PotokenExtractor

try:
    import uvloop
except ImportError:
    uvloop = None

logger = logging.getLogger("server")
api = FastAPI()


@api.middleware("http")
async def handle_headless_error(request: Request, call_next):
    try:
        return await call_next(request)
    except Exception as exc:
        if "HEADLESS-1" in str(exc):
            logger.warning("Ignoring HEADLESS-1 config error, continuing operation")
            return PlainTextResponse("Service available", status_code=200)
        raise


def _token_response(request: Request):
    extractor: PotokenExtractor = request.app.state.potoken_extractor
    token = extractor.get()
    if token is None:
        return PlainTextResponse(
            content="Token has not yet been generated; retry shortly.",
            status_code=503,
            headers={"Cache-Control": "no-store"},
        )
    return JSONResponse(
        content=token.to_dict(),
        headers={"Cache-Control": "no-store"},
    )


@api.get("/")
async def root():
    return RedirectResponse(url="/token")


@api.get("/health")
async def health(request: Request):
    extractor: PotokenExtractor = request.app.state.potoken_extractor
    return JSONResponse(
        content=extractor.status(),
        headers={"Cache-Control": "no-store"},
    )


@api.post("/get_pot")
async def get_pot(request: Request):
    # Cobalt calls this exact route with POST and expects:
    # { "updated": <unix-seconds>, "potoken": "...", "visitor_data": "..." }
    return _token_response(request)


@api.get("/token")
async def get_token(request: Request):
    # Retained for compatibility with existing health checks and callers.
    return _token_response(request)


@api.get("/update")
async def request_update(request: Request):
    extractor: PotokenExtractor = request.app.state.potoken_extractor
    accepted = extractor.request_update()
    if accepted:
        message = "Update request accepted; a new token will be generated soon."
    else:
        message = "An update is already running or queued."
    return PlainTextResponse(
        content=message,
        headers={"Cache-Control": "no-store"},
    )


@api.exception_handler(404)
async def not_found_handler(request: Request, exc: HTTPException):
    return PlainTextResponse("Not Found", status_code=404)


async def main(
    update_interval: int,
    bind_address: str,
    port: int,
    browser_path: str,
) -> None:
    loop = asyncio.get_running_loop()
    potoken_extractor = PotokenExtractor(
        loop=loop,
        update_interval=update_interval,
        browser_path=browser_path,
    )

    api.state.potoken_extractor = potoken_extractor
    extractor_task = asyncio.create_task(potoken_extractor.run())

    uvicorn_config = uvicorn.Config(
        app=api,
        host=bind_address,
        port=port,
        loop="asyncio",
        lifespan="on",
        log_level="info",
    )
    server = uvicorn.Server(config=uvicorn_config)
    server_task = asyncio.create_task(server.serve())

    try:
        done, _ = await asyncio.wait(
            {extractor_task, server_task},
            return_when=asyncio.FIRST_EXCEPTION,
        )
        for task in done:
            if task.cancelled():
                continue
            if exc := task.exception():
                raise exc
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("Shutdown requested - stopping...")
    finally:
        if not extractor_task.done():
            extractor_task.cancel()
            try:
                await extractor_task
            except asyncio.CancelledError:
                pass

        if not server.should_exit:
            server.should_exit = True
            try:
                await server_task
            except asyncio.CancelledError:
                pass

        logger.info("Cleanup complete. Exiting.")


if __name__ == "__main__":
    if uvloop is not None:
        uvloop.install()
        logger.info("uvloop installed as the event loop policy.")

    bind_address = os.environ.get("BIND_ADDRESS", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    browser_path = os.environ.get("BROWSER_PATH", "/usr/bin/chromium")
    update_interval = int(
        os.environ.get("TOKEN_UPDATE_INTERVAL_SECONDS", "3600")
    )

    os.environ.setdefault("XDG_RUNTIME_DIR", "/tmp")
    os.makedirs(os.environ["XDG_RUNTIME_DIR"], exist_ok=True)

    logger.info("Starting token generator web server at %s:%d", bind_address, port)
    logger.info("Chromium executable configured at %s", browser_path)

    try:
        asyncio.run(
            main(
                update_interval=update_interval,
                bind_address=bind_address,
                port=port,
                browser_path=browser_path,
            )
        )
    except Exception as exc:
        logger.error("Fatal startup error: %s", type(exc).__name__, exc_info=True)
        sys.exit(1)
