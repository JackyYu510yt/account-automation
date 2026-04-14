import sys
sys.dont_write_bytecode = True

VERSION = "2.3.0"

"""
Account Setup Orchestrator — runs all stages on accounts in parallel.
Two-phase approach:
  Phase 1: Open ALL browsers in parallel (proven 10/10 3x method)
  Phase 2: Run stages on each browser in parallel

Usage:
  py -3 -u account_setup_orchestrator.py 3          # single account (index 3)
  py -3 -u account_setup_orchestrator.py 1 2        # two accounts in parallel
  py -3 -u account_setup_orchestrator.py 0 1 2 3    # four accounts in parallel
"""
import sys
import time
import subprocess
import os
import re
import threading
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import requests as http_requests

from stages.shared_utils import save_secret, load_secret_from_file, _stop_event_local, _reconnect_info_local
from stages.stage_0_browser import (
    open_adspower_browser, close_adspower_browser, get_adspower_profiles, api_get,
    nuclear_cleanup
)
from stages.stage_1_popup import disable_popup_blocker
from stages.stage_2_login import sign_into_youtube
from stages.stage_3_2fa import setup_2fa
from stages.stage_4_channel import setup_youtube_channel
from stages.stage_5_email import set_contact_email
from stages.stage_6_studio import setup_studio_settings
from stages.stage_7_signout import sign_out_gmail

SUPABASE_URL = "https://uclagnhcursxgvjhqhai.supabase.co"
SUPABASE_KEY = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6InVjbGFnbmhjdXJzeGd2amhxaGFpIiwicm9sZSI6ImFub24iLCJpYXQiOjE3NzI0MzE1NzMsImV4cCI6MjA4ODAwNzU3M30.AWKIi3F7RlgvrDqYgTSDYBzNgqGB4DcFfkLOS9eZMN8"

SUPABASE_HEADERS = {
    "apikey": SUPABASE_KEY,
    "Authorization": f"Bearer {SUPABASE_KEY}",
    "Content-Type": "application/json",
    "Prefer": "return=minimal"
}

ACCOUNT_IDXS = [int(x) for x in sys.argv[1:]] if len(sys.argv) > 1 else [3]
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def check_stop(account_idx):
    """Returns True if stop flag exists for this account (1-indexed)."""
    flag = os.path.join(SCRIPT_DIR, "logs", f"stop_{account_idx+1}.flag")
    if os.path.exists(flag):
        try:
            os.remove(flag)
        except Exception:
            pass
        return True
    return False


def ts():
    return datetime.now().strftime("%H:%M:%S")


def log(msg):
    print(f"[{ts()}] {msg}", flush=True)


_supabase_lock = threading.Lock()

def sync_to_supabase(gmail, updates, critical=False):
    """Sync account fields to Supabase. By default fire-and-forget; if critical=True,
    raises on any failure (network error, non-2xx response, email not found in tmData)."""
    with _supabase_lock:
        try:
            resp = http_requests.get(
                f"{SUPABASE_URL}/rest/v1/app_data?select=*&key=eq.main",
                headers={"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"},
                timeout=10
            )
            resp.raise_for_status()
            value = resp.json()[0]["value"]
            found = False
            for section_key in value.get("tmData", {}):
                for batch in value["tmData"][section_key]:
                    for mgr in batch.get("managers", []):
                        for acc in mgr.get("accounts", []):
                            if acc.get("email", "").strip().lower() == gmail.strip().lower():
                                acc.update(updates)
                                found = True
            if not found:
                msg = f"Supabase sync: {gmail} not found in tmData (no PATCH performed)"
                log(msg)
                if critical:
                    raise Exception(msg)
                return
            patch_resp = http_requests.patch(
                f"{SUPABASE_URL}/rest/v1/app_data?key=eq.main",
                headers=SUPABASE_HEADERS,
                json={"value": value},
                timeout=10
            )
            patch_resp.raise_for_status()
        except Exception as e:
            log(f"Supabase sync error for {gmail}: {str(e)[:120]}")
            if critical:
                raise


# Which TM to use — set via env or defaults
TM_SECTION = os.environ.get("TM_SECTION", "politics")  # ai or politics
TM_DATE = os.environ.get("TM_DATE", "4-1-26")
TM_NAME = os.environ.get("TM_NAME", "TM2")


def fetch_account_data(account_idx):
    """Fetch account details from Supabase for the configured TM."""
    resp = http_requests.get(
        f"{SUPABASE_URL}/rest/v1/app_data?select=*&key=eq.main",
        headers={"apikey": SUPABASE_KEY, "Authorization": f"Bearer {SUPABASE_KEY}"},
        timeout=10
    )
    data = resp.json()
    value = data[0]["value"]
    for batch in value["tmData"][TM_SECTION]:
        if batch["date"] == TM_DATE:
            for mgr in batch["managers"]:
                if mgr["name"] == TM_NAME:
                    acc = mgr["accounts"][account_idx]
                    email = acc["email"].strip()
                    password = acc["pass"].strip()
                    recovery = acc.get("recovery", "").strip()
                    twofa = ""
                    if isinstance(acc.get("twoFA"), str) and len(acc["twoFA"]) > 10:
                        twofa = acc["twoFA"]
                    elif "2FA:" in acc.get("notes", ""):
                        m = re.search(r'2FA:\s*([a-z0-9 ]+)', acc["notes"], re.I)
                        if m:
                            twofa = m.group(1).strip()
                    if not twofa:
                        twofa = load_secret_from_file(email)
                        if twofa:
                            log(f"Recovered {email} 2FA from local file (Supabase had none)")
                    tm_email = mgr.get("email", "").split(":")[0] if mgr.get("email") else ""
                    return email, password, recovery, twofa, tm_email
    raise Exception(f"Account index {account_idx} not found in {TM_NAME} {TM_DATE}")


def run_stages(account_idx, driver, gmail, password, recovery, totp_secret, tm_manager, profile_id):
    """Run all stages on an already-open browser. Returns (account_idx, success, error)."""

    def alog(msg):
        print(f"[{ts()}] [{account_idx+1:2d}] {msg}", flush=True)

    def log_url():
        try:
            alog(f"URL: {driver.current_url}")
        except Exception:
            pass

    def take_screenshot(label):
        try:
            safe_email = gmail.split("@")[0][:20]
            ts_str = datetime.now().strftime("%H%M%S")
            path = os.path.join(SCRIPT_DIR, "screenshots", f"fail_{safe_email}_{ts_str}_{label}.png")
            os.makedirs(os.path.dirname(path), exist_ok=True)
            driver.save_screenshot(path)
            alog(f"Screenshot saved: {path}")
        except Exception:
            alog("Screenshot failed.")

    def recover_tab(start_url):
        """Recover from a tab crash: open a new tab, navigate it, then close the crashed one.
        Falls back to geckodriver reconnect if tab recovery fails.
        Returns True if recovered, False if unrecoverable."""
        try:
            # Capture the crashed handle BEFORE opening the new tab
            try:
                crashed_handle = driver.current_window_handle
            except Exception:
                crashed_handle = None

            # Open new tab — Selenium auto-switches to it
            driver.switch_to.new_window('tab')
            new_handle = driver.current_window_handle

            # Navigate the new tab FIRST — guarantees a working tab even if close hangs
            time.sleep(2)
            from stages.shared_utils import safe_navigate
            safe_navigate(driver, start_url, alog)
            alog("Recovery tab navigated.")

            # Close the crashed tab — isolated so a hung close can't kill recovery
            if crashed_handle and crashed_handle != new_handle:
                try:
                    driver.switch_to.window(crashed_handle)
                    driver.close()
                except Exception:
                    pass
                # Ensure we end up on the new tab
                try:
                    driver.switch_to.window(new_handle)
                except Exception:
                    pass
                alog("Crashed tab closed.")

            return True
        except Exception:
            # Tab recovery failed — try geckodriver reconnect
            alog("Tab recovery failed — trying geckodriver reconnect...")
            try:
                from stages.shared_utils import reconnect_driver, safe_navigate as sn
                if reconnect_driver(driver, alog):
                    sn(driver, start_url, alog)
                    return True
            except Exception:
                pass
            return False

    def is_tab_crashed():
        """Check if the current page is a crash page. Only returns True for confirmed crashes."""
        try:
            page_text = driver.find_element(
                __import__('selenium.webdriver.common.by', fromlist=['By']).By.TAG_NAME, "body"
            ).text.lower()
            return "your tab just crashed" in page_text or "gah" in page_text
        except Exception:
            # Can't read the page — not necessarily a crash, could be slow/blank
            return False

    def run_with_crash_recovery(stage_name, stage_fn, start_url, max_retries=2):
        """Run a stage function with automatic tab crash recovery.
        On confirmed crash: recover tab, navigate to start_url, retry the stage.
        On unreadable page: try a simple refresh before giving up."""
        for attempt in range(max_retries + 1):
            try:
                return stage_fn()
            except Exception as e:
                error_msg = str(e).lower()
                # Don't retry account-level errors or user stops
                if any(x in error_msg for x in ["stopped by user", "signin/rejected", "recaptcha", "wrong password"]):
                    raise
                if attempt >= max_retries:
                    raise
                # Confirmed tab crash — full recovery
                if is_tab_crashed():
                    alog(f"Tab crashed during {stage_name} — recovering (attempt {attempt+1}/{max_retries})...")
                    if recover_tab(start_url):
                        alog(f"Recovered! Retrying {stage_name}...")
                        continue
                    else:
                        alog(f"Recovery failed for {stage_name}.")
                        raise
                # Not a crash — try a simple refresh and retry
                alog(f"{stage_name} failed ({str(e)[:50]}) — refreshing and retrying (attempt {attempt+1}/{max_retries})...")
                try:
                    from stages.shared_utils import safe_navigate
                    safe_navigate(driver, start_url, alog)
                except Exception:
                    raise e  # refresh failed, raise original error
                continue

    # Stop event for this account — shared with watchdog and stages' _is_stopped()
    stop_event = threading.Event()
    _stop_event_local.evt = stop_event

    # Watchdog thread — polls flag file every 1s, sets stop_event when found
    def watchdog():
        while not stop_event.is_set():
            if check_stop(account_idx):
                alog("Stop flag detected.")
                stop_event.set()
                return
            time.sleep(1)

    watchdog_thread = threading.Thread(target=watchdog, daemon=True)
    watchdog_thread.start()

    def stopped():
        """Check if stop was requested. If yes, sign out and return True."""
        if not stop_event.is_set():
            return False
        alog("Stopped by user.")
        sign_out_gmail(driver, alog)
        alog("Closing browser...")
        close_adspower_browser(profile_id)
        alog("Browser closed.")
        return True

    try:
        # === STAGE 1: DISABLE POPUP BLOCKER ===

        if stopped():
            return (account_idx, False, "Stopped by user")
        alog("STAGE 1: Popup blocker...")
        t0 = time.time()
        run_with_crash_recovery("Stage 1", lambda: disable_popup_blocker(driver, alog), "about:blank")
        alog(f"Done ({time.time()-t0:.1f}s)")
        log_url()

        # === STAGE 2: LOGIN ===

        if stopped():
            return (account_idx, False, "Stopped by user")
        t0 = time.time()
        if not totp_secret:
            # No 2FA secret — go to 2FA page first, login there, set up 2FA
            alog("STAGE 2: 2FA page + Login...")
            alog("Navigating to myaccount.google.com/signinoptions/twosv")
            from stages.shared_utils import safe_navigate
            safe_navigate(driver, "https://myaccount.google.com/signinoptions/twosv", alog)
            time.sleep(5)
            log_url()
            run_with_crash_recovery("Stage 2",
                lambda: sign_into_youtube(driver, gmail, password, recovery, totp_secret, alog),
                "https://myaccount.google.com/signinoptions/twosv")
            alog(f"Login done ({time.time()-t0:.1f}s)")
            log_url()

            # === STAGE 3: 2FA SETUP ===
            if stopped():
                return (account_idx, False, "Stopped by user")
            alog("STAGE 3: 2FA setup...")
            t0 = time.time()
            secret = run_with_crash_recovery("Stage 3",
                lambda: setup_2fa(driver, password, alog, gmail),
                "https://myaccount.google.com/signinoptions/twosv")
            if secret:
                totp_secret = secret
                alog(f"2FA set up! Secret: {totp_secret}")
                save_secret(gmail, totp_secret)
                sync_to_supabase(gmail, {"twoFA": totp_secret}, critical=True)
            else:
                alog("2FA already enabled.")
            alog(f"Done ({time.time()-t0:.1f}s)")
            log_url()
        else:
            # Has 2FA secret — login via YouTube directly, skip 2FA page
            alog("STAGE 2: Login (2FA exists, skipping 2FA page)...")
            run_with_crash_recovery("Stage 2",
                lambda: sign_into_youtube(driver, gmail, password, recovery, totp_secret, alog),
                "https://www.youtube.com/")
            alog(f"Login done ({time.time()-t0:.1f}s)")
            log_url()
            alog("STAGE 3: Skipped (2FA secret exists)")
            # Ensure 2FA secret is synced to Supabase (may have been saved locally but not synced)
            sync_to_supabase(gmail, {"twoFA": totp_secret}, critical=True)

        # === STAGE 4: YOUTUBE STUDIO ===

        if stopped():
            return (account_idx, False, "Stopped by user")
        alog("STAGE 4: YouTube Studio...")
        t0 = time.time()
        alog("Navigating to studio.youtube.com")
        run_with_crash_recovery("Stage 4",
            lambda: setup_youtube_channel(driver, alog, gmail, password, recovery, totp_secret),
            "https://studio.youtube.com/")
        alog(f"Done ({time.time()-t0:.1f}s)")
        log_url()

        # Sync channel ID
        ch_match = re.search(r'studio\.youtube\.com/channel/(UC[a-zA-Z0-9_-]+)', driver.current_url)
        if ch_match:
            channel_id = ch_match.group(1)
            alog(f"Channel ID: {channel_id}")
            sync_to_supabase(gmail, {"channelId": channel_id})

        # === STAGE 5: CONTACT EMAIL ===

        if stopped():
            return (account_idx, False, "Stopped by user")
        alog("STAGE 5: Contact email...")
        t0 = time.time()
        run_with_crash_recovery("Stage 5",
            lambda: set_contact_email(driver, gmail, alog, password, recovery, totp_secret),
            "https://studio.youtube.com/")
        alog(f"Done ({time.time()-t0:.1f}s)")
        log_url()

        # === STAGE 6: STUDIO SETTINGS ===

        if stopped():
            return (account_idx, False, "Stopped by user")
        alog("STAGE 6: Studio settings...")
        t0 = time.time()
        for stage6_attempt in range(3):
            result = run_with_crash_recovery("Stage 6",
                lambda: setup_studio_settings(driver, gmail, password, totp_secret, tm_manager, alog),
                "https://studio.youtube.com/")
            if result is None:
                # Success
                break
            elif result == "needs_2fa":
                # 2FA not enabled — go set it up now, then retry
                alog("STAGE 6a: 2FA setup required for verification...")
                log_url()
                t0_2fa = time.time()
                secret = setup_2fa(driver, password, alog, gmail, totp_secret)
                if secret:
                    totp_secret = secret
                    alog(f"2FA set up! Secret: {totp_secret}")
                    save_secret(gmail, totp_secret)
                    sync_to_supabase(gmail, {"twoFA": totp_secret}, critical=True)
                else:
                    alog("2FA enabled.")
                alog(f"2FA done ({time.time()-t0_2fa:.1f}s)")
                if stopped():
                    return (account_idx, False, "Stopped by user")
                alog("Retrying studio settings...")
            elif result == "invite_failed":
                alog(f"Invite failed (attempt {stage6_attempt+1}/3) — retrying...")
                if stopped():
                    return (account_idx, False, "Stopped by user")
            else:
                break
        else:
            raise Exception(f"Studio settings failed after 3 attempts — last result: {result}")
        alog(f"Done ({time.time()-t0:.1f}s)")
        log_url()

        # Sync mgrInvited
        sync_to_supabase(gmail, {"mgrInvited": True})

        # === STAGE 7: SIGN OUT ===

        if stopped():
            return (account_idx, False, "Stopped by user")
        alog("STAGE 7: Sign out...")
        t0 = time.time()
        run_with_crash_recovery("Stage 7",
            lambda: sign_out_gmail(driver, alog),
            "https://accounts.google.com/Logout")
        alog(f"Done ({time.time()-t0:.1f}s)")
        log_url()

        alog("SUCCESS!")
        stop_event.set()  # stop the watchdog
        # Final sync — ensure all data is in Supabase regardless of which stages ran
        final_sync = {"status": "Success"}
        if totp_secret:
            final_sync["twoFA"] = totp_secret
        try:
            ch_match = re.search(r'studio\.youtube\.com/channel/(UC[a-zA-Z0-9_-]+)', driver.current_url)
            if ch_match:
                final_sync["channelId"] = ch_match.group(1)
        except Exception:
            pass
        sync_to_supabase(gmail, final_sync)
        return (account_idx, True, "")

    except Exception as e:
        was_stopped = stop_event.is_set()  # check BEFORE setting
        stop_event.set()  # stop the watchdog
        error_msg = str(e)

        # Check if this was a user stop (stage raised during _is_stopped check)
        if "stopped by user" in error_msg.lower() or was_stopped:
            alog("Stopped by user.")
            sign_out_gmail(driver, alog)
            alog("Closing browser...")
            close_adspower_browser(profile_id)
            alog("Browser closed.")
            return (account_idx, False, "Stopped by user")

        alog(f"FAILED: {error_msg}")
        log_url()
        take_screenshot("error")

        # Account-level errors — sign out, close browser
        account_errors = ["signin/rejected", "recaptcha", "account recovery", "wrong password", "incorrect password"]
        is_account_error = any(err in error_msg.lower() for err in account_errors)

        if is_account_error:
            alog("Account error.")
            sync_to_supabase(gmail, {"status": "Account Error"})
            if "signin/rejected" in error_msg.lower() or "recaptcha" in error_msg.lower():
                alog(f"WARNING: Profile {account_idx+1} IP may be flagged. Consider changing proxy.")
            sign_out_gmail(driver, alog)
            alog("Closing browser...")
            close_adspower_browser(profile_id)
            alog("Browser closed.")
        else:
            alog("Browser left open for inspection.")
        return (account_idx, False, error_msg)


def main():
    log("=" * 60)
    log(f"ORCHESTRATOR v{VERSION} — {len(ACCOUNT_IDXS)} ACCOUNT(S)")
    log(f"Accounts: {[i+1 for i in ACCOUNT_IDXS]}")
    log("=" * 60)

    profiles = get_adspower_profiles()
    log(f"Found {len(profiles)} profiles")

    # Fetch all account data upfront
    account_data = {}
    for idx in ACCOUNT_IDXS:
        gmail, password, recovery, totp_secret, tm_manager = fetch_account_data(idx)
        account_data[idx] = (gmail, password, recovery, totp_secret, tm_manager)
        log(f"  [{idx+1:2d}] {gmail[:30]}... 2FA:{'YES' if totp_secret else 'NO'}")

    # ── CLEANUP ──
    log("")
    log("=== CLEANUP ===")

    # Clean up stale stop flags
    logs_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs")
    if os.path.exists(logs_dir):
        for f in os.listdir(logs_dir):
            if f.startswith("stop_") and f.endswith(".flag"):
                os.remove(os.path.join(logs_dir, f))

    log("Cleaning up...")
    nuclear_cleanup()
    log("Clean.")

    # ── OPEN BROWSERS + RUN STAGES (max 10 stages concurrent) ──
    log("")
    log("=== RUNNING ACCOUNTS ===")
    start = time.time()
    stage_semaphore = threading.Semaphore(10)

    def run_account(idx):
        pid = profiles[idx]["user_id"]
        name = profiles[idx].get("name", pid)
        gmail, password, recovery, totp_secret, tm_manager = account_data[idx]

        # Open browser
        try:
            log(f"  [{idx+1:2d}] Opening {name}...")
            t0 = time.time()
            def open_log(msg):
                log(f"  [{idx+1:2d}] {msg}")
            driver, _debug = open_adspower_browser(pid, log_fn=open_log)
            if driver is None:
                raise Exception(_debug.get("error", "Browser open returned None"))
            elapsed = time.time() - t0
            log(f"  [{idx+1:2d}] OK  {name} ({elapsed:.1f}s)")
        except Exception as e:
            elapsed = time.time() - t0
            log(f"  [{idx+1:2d}] FAIL {name} ({elapsed:.1f}s): {str(e)[:60]}")
            return (idx, False, f"Browser open failed: {str(e)[:60]}")

        # Set reconnect info so safe_navigate can recover from dead geckodriver
        _reconnect_info_local.info = {
            'profile_id': pid,
            'geckodriver_path': _debug.get('geckodriver_path', ''),
            'marionette_port': _debug.get('marionette_port', 0),
        }

        # Run stages — max 5 concurrent
        stage_semaphore.acquire()
        try:
            result = run_stages(idx, driver, gmail, password, recovery, totp_secret, tm_manager, pid)
        finally:
            stage_semaphore.release()

        if result[1]:  # success — close browser (logout already done in Stage 7)
            close_adspower_browser(pid)
        return result

    results = []
    with ThreadPoolExecutor(max_workers=len(ACCOUNT_IDXS)) as pool:
        futures = []
        for idx in ACCOUNT_IDXS:
            f = pool.submit(run_account, idx)
            futures.append((idx, f))
            if idx != ACCOUNT_IDXS[-1]:
                time.sleep(5)
        for idx, f in futures:
            try:
                results.append(f.result())
            except Exception as e:
                log(f"  [{idx+1:2d}] Error: {str(e)[:60]}")
                results.append((idx, False, str(e)[:60]))

    elapsed = time.time() - start
    ok = sum(1 for _, s, _ in results if s)

    log("")
    log("=" * 60)
    log(f"RESULTS: {ok}/{len(results)} in {elapsed:.0f}s")
    for idx, success, err in results:
        icon = "OK" if success else "FAIL"
        gmail = account_data[idx][0]
        log(f"  [{idx+1:2d}] {icon:4s} {gmail[:35]}  {err}")
    log("=" * 60)


if __name__ == "__main__":
    main()
