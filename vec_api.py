import json
import os
import random
import re
import sys
import threading
import time
import requests
from flask import Flask, jsonify, request
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SMC_HOMEPAGE = "https://www.smcinsurance.com/"
SMC_API = "https://www.smcinsurance.com/central/centralcall/CallReqWithHeader"

DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"
)


class RequestRateLimiter:
    """Thread-safe minimum spacing between outgoing requests."""

    def __init__(self, min_interval: float = 0.6, jitter: float = 0.25):
        self.min_interval = min_interval
        self.jitter = jitter
        self._lock = threading.Lock()
        self._next_allowed = 0.0

    def wait(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._next_allowed:
                time.sleep(self._next_allowed - now)
            delay = self.min_interval + random.uniform(0.0, self.jitter)
            self._next_allowed = time.monotonic() + delay


class TTLCache:
    """Thread-safe in-memory cache to absorb duplicate burst hits."""

    def __init__(self, ttl_seconds: int = 300, max_size: int = 512):
        self.ttl_seconds = ttl_seconds
        self.max_size = max_size
        self._lock = threading.Lock()
        self._store: dict[str, tuple[float, dict]] = {}

    def get(self, key: str) -> dict | None:
        now = time.monotonic()
        with self._lock:
            item = self._store.get(key)
            if not item:
                return None
            expires_at, value = item
            if now >= expires_at:
                self._store.pop(key, None)
                return None
            return dict(value)

    def set(self, key: str, value: dict) -> None:
        now = time.monotonic()
        with self._lock:
            if len(self._store) >= self.max_size:
                expired_keys = [
                    k for k, (exp, _) in self._store.items() if now >= exp
                ]
                for k in expired_keys:
                    self._store.pop(k, None)
                if len(self._store) >= self.max_size:
                    oldest_key = next(iter(self._store))
                    self._store.pop(oldest_key, None)
            self._store[key] = (now + self.ttl_seconds, dict(value))


class VehicleToMobile:
    def __init__(
        self,
        timeout: float = 15.0,
        smc_min_interval: float = 0.4,
        parivahan_min_interval: float = 1.0,
        cache_ttl: int = 300,
    ):
        self.timeout = timeout
        self._smc_limiter = RequestRateLimiter(min_interval=smc_min_interval, jitter=0.2)
        self._parivahan_limiter = RequestRateLimiter(
            min_interval=parivahan_min_interval, jitter=0.4
        )
        self._cache = TTLCache(ttl_seconds=cache_ttl, max_size=512)

    def _build_session(self, headers: dict | None = None) -> requests.Session:
        """Create an isolated session with transport-level retries."""
        session = requests.Session()
        retry = Retry(
            total=2,
            connect=2,
            read=2,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(["GET", "POST"]),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
        session.mount("https://", adapter)
        session.mount("http://", adapter)

        base_headers = {
            "User-Agent": DEFAULT_UA,
            "Accept-Language": "en-US,en;q=0.9",
            "Connection": "close",
        }
        if headers:
            base_headers.update(headers)
        session.headers.update(base_headers)
        return session

    def _sleep_paced(self, limiter: RequestRateLimiter, base_delay: float = 0.4) -> None:
        limiter.wait()
        if base_delay > 0:
            time.sleep(base_delay + random.uniform(0.0, 0.25))

    def fetch_vehicle_data(self, vehicle_number: str) -> dict | None:
        """Fetch vehicle details from SMC Insurance using an isolated session."""
        vehicle_number = (vehicle_number or "").strip().upper()
        if not vehicle_number:
            return None

        for attempt in range(2):
            try:
                with self._build_session({
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Referer": SMC_HOMEPAGE,
                }) as session:
                    self._smc_limiter.wait()
                    home_res = session.get(SMC_HOMEPAGE, timeout=self.timeout)
                    if home_res.status_code != 200:
                        time.sleep(0.5 * (attempt + 1))
                        continue

                    mcbc_cookie = session.cookies.get("MCBC")
                    if not mcbc_cookie:
                        time.sleep(0.5 * (attempt + 1))
                        continue

                    payload = {
                        "url": "GetVaahanDetailsByVehicleNo",
                        "props": [vehicle_number, "", "0"],
                    }
                    api_headers = {
                        "Accept": "application/json, text/plain, */*",
                        "Content-Type": "application/json",
                        "Origin": "https://www.smcinsurance.com",
                        "Referer": SMC_HOMEPAGE,
                        "Cookie": f"MCBC={mcbc_cookie}",
                    }

                    self._smc_limiter.wait()
                    api_res = session.post(
                        SMC_API, json=payload, headers=api_headers, timeout=self.timeout
                    )
                    if api_res.status_code != 200:
                        time.sleep(0.5 * (attempt + 1))
                        continue

                    data = api_res.json()
                    if isinstance(data, dict) and data.get("statusCode") == 200 and data.get("response"):
                        return data["response"]

                    return None

            except (requests.RequestException, ValueError) as exc:
                print(f"SMC attempt {attempt + 1} failed: {exc}")
                time.sleep(0.8 * (attempt + 1))

        return None

    @staticmethod
    def _extract_viewstate(html_or_xml: str) -> str | None:
        partial_match = re.search(
            r'<update[^>]*javax\.faces\.ViewState[^>]*><!\[CDATA\[(.*?)\]\]></update>',
            html_or_xml,
            re.DOTALL | re.I,
        )
        if partial_match:
            return partial_match.group(1).strip()

        input_match = re.search(
            r'<input[^>]*name="javax\.faces\.ViewState"[^>]*value="([^"]+)"',
            html_or_xml,
            re.I,
        )
        if input_match:
            return input_match.group(1).strip()

        return None

    def fetch_mobile_parivahan(self, vehicle: str, last5: str) -> str | None:
        """Fetch mobile number from Parivahan using an isolated session per attempt."""
        hp_url = (
            "https://vahan.parivahan.gov.in/vahanservice/vahan/ui/"
            "statevalidation/homepage.xhtml?statecd=Mzc2MzM2MzAzNjY0MzIzODM3NjIzNjY0MzY2MjM3NDQ0Yw=="
        )
        hb_url = "https://vahan.parivahan.gov.in/vahanservice/vahan/ui/statevalidation/homepage.xhtml"
        li_url = "https://vahan.parivahan.gov.in/vahanservice/vahan/ui/usermgmt/login.xhtml"
        fr_url = (
            "https://vahan.parivahan.gov.in/vahanservice/vahan/ui/"
            "balanceservice/form_reschedule_fitness.xhtml"
        )

        ajax_headers = {
            "Accept": "application/xml, text/xml, */*; q=0.01",
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Faces-Request": "partial/ajax",
            "X-Requested-With": "XMLHttpRequest",
            "Origin": "https://vahan.parivahan.gov.in",
            "Referer": hp_url,
        }

        for attempt in range(2):
            try:
                with self._build_session({
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Encoding": "gzip, deflate",
                }) as session:
                    # Step 1: Homepage
                    self._sleep_paced(self._parivahan_limiter, 0.5)
                    r = session.get(hp_url, timeout=self.timeout)
                    vs = self._extract_viewstate(r.text)
                    if not vs:
                        continue

                    cid_match = re.search(
                        r'<div[^>]*id="(j_idt\d+)"[^>]*class="[^"]*ui-chkbox',
                        r.text,
                        re.I,
                    )
                    cid = cid_match.group(1) if cid_match else "j_idt193"

                    # Step 2: Select office
                    self._sleep_paced(self._parivahan_limiter, 0.5)
                    r = session.post(
                        hb_url,
                        data={
                            "javax.faces.partial.ajax": "true",
                            "javax.faces.source": "fit_c_office_to",
                            "javax.faces.partial.execute": "fit_c_office_to",
                            "javax.faces.behavior.event": "change",
                            "javax.faces.partial.event": "change",
                            "homepageformid": "homepageformid",
                            "fit_c_office_to_input": "1",
                            "javax.faces.ViewState": vs,
                        },
                        headers=ajax_headers,
                        timeout=self.timeout,
                    )
                    vs = self._extract_viewstate(r.text) or vs

                    # Step 3: Checkbox
                    self._sleep_paced(self._parivahan_limiter, 0.5)
                    r = session.post(
                        hb_url,
                        data={
                            "javax.faces.partial.ajax": "true",
                            "javax.faces.source": cid,
                            "javax.faces.partial.execute": cid,
                            "javax.faces.partial.render": "proccedHomeButtonId",
                            "javax.faces.behavior.event": "change",
                            "homepageformid": "homepageformid",
                            f"{cid}_input": "on",
                            "javax.faces.ViewState": vs,
                        },
                        headers=ajax_headers,
                        timeout=self.timeout,
                    )
                    vs = self._extract_viewstate(r.text) or vs

                    # Step 4: Proceed button
                    self._sleep_paced(self._parivahan_limiter, 0.5)
                    r = session.post(
                        hb_url,
                        data={
                            "javax.faces.partial.ajax": "true",
                            "javax.faces.source": "proccedHomeButtonId",
                            "javax.faces.partial.execute": "@all",
                            "proccedHomeButtonId": "proccedHomeButtonId",
                            "homepageformid": "homepageformid",
                            f"{cid}_input": "on",
                            "javax.faces.ViewState": vs,
                        },
                        headers=ajax_headers,
                        timeout=self.timeout,
                    )
                    vs = self._extract_viewstate(r.text) or vs

                    # Step 5: Dialog button
                    dlg_match = re.search(
                        r'id="(j_idt\d+)"[^>]*class="[^"]*ui-button',
                        r.text,
                        re.I,
                    )
                    dlg = dlg_match.group(1) if dlg_match else "j_idt536"

                    self._sleep_paced(self._parivahan_limiter, 0.5)
                    r = session.post(
                        hb_url,
                        data={
                            "javax.faces.partial.ajax": "true",
                            "javax.faces.source": dlg,
                            "javax.faces.partial.execute": "@all",
                            dlg: dlg,
                            "homepageformid": "homepageformid",
                            f"{cid}_input": "on",
                            "javax.faces.ViewState": vs,
                        },
                        headers=ajax_headers,
                        timeout=self.timeout,
                    )
                    vs = self._extract_viewstate(r.text) or vs

                    # Step 6: Login page
                    self._sleep_paced(self._parivahan_limiter, 1.0)
                    r = session.get(
                        li_url + "?faces-redirect=true",
                        headers={"Referer": hp_url},
                        timeout=self.timeout,
                    )
                    vs = self._extract_viewstate(r.text)
                    if not vs:
                        continue

                    # Step 7: Login
                    fit_match = re.search(
                        r'id="(j_idt\d+)"[^>]*name="\1"[^>]*type="submit"',
                        r.text,
                        re.I,
                    )
                    fit = fit_match.group(1) if fit_match else "j_idt506"

                    self._sleep_paced(self._parivahan_limiter, 1.0)
                    session.post(
                        li_url,
                        data={
                            "loginForm": "loginForm",
                            fit: fit,
                            "javax.faces.ViewState": vs,
                            "fitbalcTest": "fitbalcTest",
                            "pur_cd": "86",
                        },
                        headers={
                            "Content-Type": "application/x-www-form-urlencoded",
                            "Origin": "https://vahan.parivahan.gov.in",
                            "Referer": li_url + "?faces-redirect=true",
                        },
                        timeout=self.timeout,
                    )

                    # Step 8: Form page
                    self._sleep_paced(self._parivahan_limiter, 1.0)
                    r = session.get(
                        fr_url,
                        headers={"Referer": li_url + "?faces-redirect=true"},
                        timeout=self.timeout,
                    )
                    vs = self._extract_viewstate(r.text)
                    if not vs:
                        continue

                    # Step 9: Validate
                    self._sleep_paced(self._parivahan_limiter, 0.5)
                    r = session.post(
                        fr_url,
                        data={
                            "javax.faces.partial.ajax": "true",
                            "javax.faces.source": "balanceFeesFine:validate_dtls",
                            "javax.faces.partial.execute": "@all",
                            "javax.faces.partial.render": "balanceFeesFine:auth_panel",
                            "balanceFeesFine:validate_dtls": "balanceFeesFine:validate_dtls",
                            "balanceFeesFine": "balanceFeesFine",
                            "balanceFeesFine:tf_reg_no": vehicle,
                            "balanceFeesFine:tf_chasis_no": last5,
                            "javax.faces.ViewState": vs,
                        },
                        headers={**ajax_headers, "Referer": fr_url},
                        timeout=self.timeout,
                    )
                    body = r.text

                    patterns = [
                        r'id="balanceFeesFine:tf_mobile"[^>]*value="(\d{10})"',
                        r'value="(\d{10})"[^>]*id="balanceFeesFine:tf_mobile"',
                        r'balanceFeesFine:tf_mobile[^>]*value="(\d{10})"',
                    ]
                    for pattern in patterns:
                        match = re.search(pattern, body, re.I)
                        if match and re.match(r"^[6-9]\d{9}$", match.group(1)):
                            return match.group(1)

                    nums = re.findall(r"\b[6-9]\d{9}\b", body)
                    if nums:
                        return nums[0]

            except requests.RequestException as exc:
                print(f"Parivahan attempt {attempt + 1} failed: {exc}")

            if attempt == 0:
                time.sleep(3.0 + random.uniform(0.5, 1.5))

        return None

    def fetch_mobile(
        self, vehicle_number: str, include_mobile: bool = False, use_cache: bool = True
    ) -> dict:
        """
        Fetch vehicle details (fast by default).
        Set include_mobile=True only when Parivahan lookup is explicitly needed.
        """
        clean_vehicle = (vehicle_number or "").strip().upper()
        if not clean_vehicle:
            return {"success": False, "error": "Vehicle number is required"}

        cache_key = f"{clean_vehicle}:{int(include_mobile)}"
        if use_cache:
            cached = self._cache.get(cache_key)
            if cached:
                cached["cached"] = True
                return cached

        try:
            vehicle_data = self.fetch_vehicle_data(clean_vehicle)
            if not vehicle_data:
                return {"success": False, "error": "Vehicle data not found"}

            chassis = str(vehicle_data.get("chassis") or "").replace(" ", "").strip()
            engine = str(vehicle_data.get("engine") or "").strip()

            if not include_mobile:
                result = {
                    "success": True,
                    "cached": False,
                    "vehicle_number": clean_vehicle,
                    "engine_number": engine,
                    "chassis_number": chassis,
                    "mobile_number": "Skipped",
                    "mobile_status": "skipped",
                    "vehicle_data": vehicle_data,
                }
                if use_cache:
                    self._cache.set(cache_key, result)
                return result

            if len(chassis) < 5:
                result = {
                    "success": True,
                    "cached": False,
                    "vehicle_number": clean_vehicle,
                    "engine_number": engine,
                    "chassis_number": chassis,
                    "mobile_number": "Not Available",
                    "mobile_status": "chassis_unavailable",
                    "vehicle_data": vehicle_data,
                }
                if use_cache:
                    self._cache.set(cache_key, result)
                return result

            mobile = self.fetch_mobile_parivahan(clean_vehicle, chassis[-5:])
            result = {
                "success": True,
                "cached": False,
                "vehicle_number": clean_vehicle,
                "engine_number": engine,
                "chassis_number": chassis,
                "mobile_number": mobile or "Not Available",
                "mobile_status": "found" if mobile else "unavailable_or_blocked",
                "vehicle_data": vehicle_data,
            }
            if use_cache:
                self._cache.set(cache_key, result)
            return result

        except Exception as exc:
            return {"success": False, "error": f"Unexpected error: {exc}"}


# ============================================
# FLASK API
# ============================================
app = Flask(__name__)
fetcher = VehicleToMobile()
API_KEY = os.environ.get("API_KEY", "").strip()


def _authorized() -> bool:
    if not API_KEY:
        return True
    provided = (
        request.headers.get("X-API-Key", "").strip()
        or request.args.get("api_key", "").strip()
    )
    return provided == API_KEY


def _get_vehicle_number() -> str:
    return request.args.get("number", "").strip().upper()


def _load_vehicle(vehicle_no: str, include_mobile: bool = False):
    if not vehicle_no:
        return None, (
            jsonify({"success": False, "error": "Missing 'number' query parameter"}),
            400,
        )

    data = fetcher.fetch_mobile(vehicle_no, include_mobile=include_mobile)
    if not data.get("success"):
        return None, (jsonify(data), 404)

    return data, None


@app.get("/")
def health():
    return jsonify({
        "status": "ok",
        "endpoints": [
            "/api/vehicle?number=MH12AB1234",
            "/api/number?number=MH12AB1234",
        ],
    })


@app.get("/api/vehicle")
def vehicle_all():
    if not _authorized():
        return jsonify({"success": False, "error": "Unauthorized"}), 401

    vehicle_no = _get_vehicle_number()
    include_mobile = request.args.get("mobile", "0") in ("1", "true", "yes")

    data, err = _load_vehicle(vehicle_no, include_mobile=include_mobile)
    if err:
        return err

    return jsonify(data), 200


@app.get("/api/number")
def number_only():
    if not _authorized():
        return jsonify({"success": False, "error": "Unauthorized"}), 401

    vehicle_no = _get_vehicle_number()
    should_try = request.args.get("try", "0") in ("1", "true", "yes")

    if not should_try:
        data, err = _load_vehicle(vehicle_no, include_mobile=False)
        if err:
            return err

        chassis = str(data.get("chassis_number") or "")
        return jsonify({
            "success": True,
            "cached": data.get("cached", False),
            "vehicle_number": data.get("vehicle_number"),
            "chassis_last5": chassis[-5:] if len(chassis) >= 5 else "",
            "mobile_number": "Not Available",
            "mobile_status": "skipped_use_try_1",
        }), 200

    data, err = _load_vehicle(vehicle_no, include_mobile=True)
    if err:
        return err

    chassis = str(data.get("chassis_number") or "")
    return jsonify({
        "success": True,
        "cached": data.get("cached", False),
        "vehicle_number": data.get("vehicle_number"),
        "chassis_last5": chassis[-5:] if len(chassis) >= 5 else "",
        "mobile_number": data.get("mobile_number", "Not Available"),
        "mobile_status": data.get("mobile_status", "unavailable_or_blocked"),
    }), 200


if __name__ == "__main__":
    if "--cli" in sys.argv:
        vehicle = input("Enter vehicle number: ").strip().upper()
        inc_mobile = os.environ.get("INCLUDE_MOBILE", "0") == "1"
        result = fetcher.fetch_mobile(vehicle, include_mobile=inc_mobile)
        print(json.dumps(result, indent=2))
    else:
        port = int(os.environ.get("PORT", 5000))
        app.run(host="0.0.0.0", port=port, threaded=True)
