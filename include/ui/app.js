const $ = (id) => document.getElementById(id);
const RAD = Math.PI / 180;
const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");

let data; // the pipeline's latest forecast
let stars; // star positions and constellation lines
let night; // the selected entry in data.nights
let hour; // the selected entry in night.hours
let view; // what the dial currently shows
let frame;

const siteOf = (n) => data.sites.find((site) => site.id === n.site_id);
const shortName = (site) => site.name.split(",")[0];
const cloudStep = (cloud) => (cloud === null ? "none" : Math.min(4, Math.floor(cloud / 20)));
const dayName = (n, options) =>
  new Date(`${n.night}T00:00Z`).toLocaleDateString("en-US", { timeZone: "UTC", ...options });
const clock = (h, site) =>
  new Date(h.time).toLocaleTimeString("en-US", {
    timeZone: site.tz, hour: "2-digit", minute: "2-digit", hourCycle: "h23",
  });
// Hours since local noon, so an evening and the following morning share one row.
const slotOf = (h, site) => (parseInt(clock(h, site), 10) + 12) % 24;
const cloudText = (h) => (h.cloud === null ? "no cloud forecast" : `${h.cloud}% cloud`);

/* Loading and updating */

async function fetchForecast() {
  const response = await fetch("forecast.json", { cache: "no-store" });
  if (response.status === 404) return null;
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  return response.json();
}

function show(forecast) {
  data = forecast;
  const hasNights = Boolean(data?.nights.some((n) => n.hours.length));
  $("main").hidden = !hasNights;
  $("empty").hidden = hasNights;
  if (!hasNights) return;

  buildTables();
  const usable = data.nights.filter((n) => n.hours.length);
  const same = night && usable.find((n) => n.site_id === night.site_id && n.night === night.night);
  const best = usable.reduce((a, b) => ((b.score ?? -1) > (a.score ?? -1) ? b : a));
  const next = same || best;
  select(next, same?.hours.find((h) => h.time === hour.time) || nearestHour(next, 12));
  showAge();
}

function showAge() {
  if (!data?.forecast_updated) return;
  const hours = Math.round((Date.now() - new Date(data.forecast_updated)) / 3.6e6);
  const age = hours < 1 ? "less than an hour" : hours === 1 ? "1 hour" : `${hours} hours`;
  $("status").textContent = `Cloud forecast issued ${age} ago`;
}

async function airflow(method, path, body) {
  const token = (await (await fetch("/auth/token")).json()).access_token;
  return fetch(`/api/v2/${path}`, {
    method,
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
}

async function useMyLocation() {
  $("locate").disabled = true;
  $("status").textContent = "Finding your location…";
  try {
    const { coords } = await new Promise((resolve, reject) =>
      navigator.geolocation.getCurrentPosition(resolve, reject, { timeout: 20000 }),
    );
    // Two decimal places is within about 1 km, which is plenty for a forecast.
    const [lat, lon] = [coords.latitude, coords.longitude].map((degrees) => Number(degrees.toFixed(2)));
    const point = await fetch(`https://api.weather.gov/points/${lat},${lon}`);
    if (point.status === 404) {
      $("status").textContent = "Forecasts are only available for places in the US.";
      return;
    }
    if (!point.ok) throw new Error(`HTTP ${point.status}`);

    const { city, state } = (await point.json()).properties.relativeLocation.properties;
    const tz = Intl.DateTimeFormat().resolvedOptions().timeZone;
    const home = { id: "home", name: `${city}, ${state}`, lat, lon, elevation_m: 0, tz };
    const variable = { key: "stargazing_home", value: JSON.stringify(home) };
    let saved = await airflow("POST", "variables", variable);
    if (saved.status === 409) saved = await airflow("PATCH", "variables/stargazing_home", variable);
    if (!saved.ok) throw new Error(`HTTP ${saved.status}`);
    await updateForecast();
  } catch (error) {
    console.error(error);
    $("status").textContent = error.code === 1
      ? "Location access is blocked. Allow it in your browser, then try again."
      : "Your location couldn’t be found. Check that location services are on, then try again.";
  } finally {
    $("locate").disabled = false;
  }
}

async function updateForecast() {
  const before = data?.generated;
  $("update").disabled = true;
  $("status").textContent = "Updating the forecast…";
  try {
    const response = await airflow("POST", "dags/ingest_weather/dagRuns", { logical_date: null });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);

    // ingest_weather triggers plan_nights, which writes a new forecast.
    for (let attempt = 0; attempt < 60; attempt++) {
      await new Promise((resolve) => setTimeout(resolve, 3000));
      const forecast = await fetchForecast();
      if (forecast && forecast.generated !== before) return show(forecast);
    }
    $("status").textContent = "This is taking longer than usual. Check ingest_weather in Airflow.";
  } catch (error) {
    console.error(error);
    $("status").textContent = "The update didn’t finish. Check that Airflow is running, then try again.";
  } finally {
    $("update").disabled = false;
  }
}

/* The nights */

function buildTables() {
  const slots = data.nights.flatMap((n) => n.hours.map((h) => slotOf(h, siteOf(n))));
  const first = Math.min(...slots);
  const last = Math.max(...slots);

  $("sites").replaceChildren(
    ...data.sites.map((site) => {
      const section = document.createElement("section");
      const table = document.createElement("table");
      section.append(Object.assign(document.createElement("h2"), { textContent: site.name }), table);

      const head = table.createTHead().insertRow();
      const heading = (text) => head.append(Object.assign(document.createElement("th"), { textContent: text }));
      heading("");
      for (let slot = first; slot <= last; slot++) {
        heading(slot % 3 === 0 ? String((slot + 12) % 24).padStart(2, "0") : "");
      }
      heading("Score");

      const body = table.createTBody();
      for (const n of data.nights.filter((entry) => entry.site_id === site.id)) {
        const row = body.insertRow();
        n.row = row;
        row.append(
          Object.assign(document.createElement("th"), {
            scope: "row", textContent: dayName(n, { weekday: "short" }) + " " + dayName(n, { day: "numeric" }),
          }),
        );
        for (let slot = first; slot <= last; slot++) {
          const cell = row.insertCell();
          const h = n.hours.find((entry) => slotOf(entry, site) === slot);
          if (h) cell.append(hourButton(n, h, site));
        }
        row.insertCell().textContent = n.score ?? "–";
      }
      return section;
    }),
  );
}

function hourButton(n, h, site) {
  const button = Object.assign(document.createElement("button"), { type: "button", className: "hour", tabIndex: -1 });
  const moon = h.moon >= 0.1 ? `, ${Math.round(h.moon * 100)}% moonlight` : "";
  const label = `${clock(h, site)}, ${cloudText(h)}${moon}`;
  button.dataset.cloud = cloudStep(h.cloud);
  button.setAttribute("aria-label", `${dayName(n, { weekday: "long" })} ${label}`);
  if (moon) button.append(Object.assign(document.createElement("i"), { className: "moon" }));
  button.onclick = () => select(n, h);
  button.onkeydown = (event) => moveSelection(event, n, h);
  button.onpointerenter = button.onfocus = () => showTip(button, label);
  button.onpointerleave = button.onblur = () => ($("tip").hidden = true);
  h.button = button;
  return button;
}

function showTip(button, text) {
  const box = button.getBoundingClientRect();
  $("tip").textContent = text;
  $("tip").hidden = false;
  const half = $("tip").offsetWidth / 2 + 4;
  $("tip").style.left = `${Math.min(innerWidth - half, Math.max(half, box.left + box.width / 2))}px`;
  $("tip").style.top = `${box.top}px`;
}

function moveSelection(event, n, h) {
  const sideways = { ArrowLeft: -1, ArrowRight: 1 }[event.key];
  const vertical = { ArrowUp: -1, ArrowDown: 1 }[event.key];
  if (!sideways && !vertical) return;
  event.preventDefault();

  let nextNight = n;
  let nextHour = h;
  if (sideways) {
    nextHour = n.hours[n.hours.indexOf(h) + sideways];
  } else {
    const order = data.sites.flatMap((s) => data.nights.filter((e) => e.site_id === s.id && e.hours.length));
    nextNight = order[order.indexOf(n) + vertical];
    nextHour = nextNight && nearestHour(nextNight, slotOf(h, siteOf(n)));
  }
  if (!nextHour) return;
  select(nextNight, nextHour);
  nextHour.button.focus();
}

function nearestHour(n, slot) {
  const distance = (h) => Math.abs(slotOf(h, siteOf(n)) - slot);
  return n.hours.reduce((a, b) => (distance(b) < distance(a) ? b : a));
}

/* The selected hour */

function select(nextNight, nextHour) {
  if (hour?.button) {
    hour.button.setAttribute("aria-pressed", "false");
    hour.button.tabIndex = -1;
    night.row.classList.remove("selected");
  }
  night = nextNight;
  hour = nextHour;
  hour.button.setAttribute("aria-pressed", "true");
  hour.button.tabIndex = 0;
  night.row.classList.add("selected");

  const site = siteOf(night);
  $("headline").textContent = `${dayName(night, { weekday: "long" })} night at ${shortName(site)}`;
  $("summary").textContent = describeNight();
  $("time").textContent = `${clock(hour, site)}, ${cloudText(hour)}`;
  $("hour").max = night.hours.length - 1;
  $("hour").value = night.hours.indexOf(hour);
  $("hour").setAttribute("aria-valuetext", $("time").textContent);
  $("planets").textContent = describePlanets();
  $("dial").setAttribute("aria-label", `Map of the sky over ${site.name} at ${clock(hour, site)}`);
  turnDial();
}

function describeNight() {
  const passes = night.passes === null
    ? "Space station passes are unavailable."
    : night.passes ? `Space station visible at ${night.passes}.` : "No visible space station passes.";
  if (night.score === null) return `Not scored: ${night.note}. ${passes}`;

  const best = Math.max(...data.nights.map((n) => n.score ?? 0));
  const score = night.score === best ? `This week’s top score, ${night.score} out of 100` : `Scores ${night.score} out of 100`;
  const moon = night.moon_pct ? `${night.moon_pct}% moonlight` : "no moonlight";
  return `${score}, with ${night.cloud_pct}% cloud and ${moon}. ${passes}`;
}

function describePlanets() {
  if (!hour.sky.length) return "The Moon and bright planets are below the horizon.";
  const points = ["north", "northeast", "east", "southeast", "south", "southwest", "west", "northwest"];
  const parts = hour.sky.map(([name, height, direction]) => {
    const level = height < 25 ? "low" : height < 55 ? "halfway up" : "high";
    return `${name === "Moon" ? "the Moon" : name} is ${level} in the ${points[Math.round(direction / 45) % 8]}`;
  });
  const text = new Intl.ListFormat("en").format(parts);
  return `${text[0].toUpperCase()}${text.slice(1)}.`;
}

/* The sky dial: a map of the whole sky, with the point overhead in the middle */

function turnDial() {
  const site = siteOf(night);
  const days = new Date(hour.time) / 864e5 + 2440587.5 - 2451545;
  const target = {
    turn: (((280.46061837 + 360.98564736629 * days + site.lon) % 360) + 360) % 360, // local sidereal time
    lat: site.lat,
    cloud: (hour.cloud ?? 0) / 100,
    planets: 1,
  };
  cancelAnimationFrame(frame);
  if (!view || reducedMotion.matches) {
    view = target;
    return drawDial();
  }

  const from = { ...view, planets: 0 };
  const turnBy = ((target.turn - from.turn + 540) % 360) - 180; // the short way round
  const began = performance.now();
  const step = (now) => {
    const t = Math.min(1, Math.max(0, (now - began) / 450));
    const ease = 1 - (1 - t) ** 3;
    const mix = (key) => from[key] + (target[key] - from[key]) * ease;
    view = { turn: from.turn + turnBy * ease, lat: mix("lat"), cloud: mix("cloud"), planets: mix("planets") };
    drawDial();
    if (t < 1) frame = requestAnimationFrame(step);
  };
  frame = requestAnimationFrame(step);
}

function drawDial() {
  const canvas = $("dial");
  const size = canvas.clientWidth;
  if (!size || !stars || !view) return;
  const scale = devicePixelRatio || 1;
  if (canvas.width !== Math.round(size * scale)) canvas.width = canvas.height = Math.round(size * scale);

  const css = getComputedStyle(document.documentElement);
  const color = (name) => css.getPropertyValue(`--${name}`).trim();
  const redLight = document.documentElement.classList.contains("red-light");
  const ctx = canvas.getContext("2d");
  const middle = size / 2;
  const radius = middle - 30;
  const font = (weight, px) => `${weight} ${px}px "National Park", sans-serif`;
  const visibility = 1 - 0.8 * view.cloud;

  const place = (height, direction) => {
    const r = (radius * (90 - height)) / 90;
    return [middle - r * Math.sin(direction * RAD), middle - r * Math.cos(direction * RAD)];
  };
  const locate = (ra, dec) => {
    const h = (view.turn - ra) * RAD;
    const [d, l] = [dec * RAD, view.lat * RAD];
    const height = Math.asin(Math.sin(d) * Math.sin(l) + Math.cos(d) * Math.cos(l) * Math.cos(h)) / RAD;
    const direction = Math.atan2(
      -Math.sin(h) * Math.cos(d),
      Math.sin(d) * Math.cos(l) - Math.cos(d) * Math.cos(h) * Math.sin(l),
    ) / RAD;
    return { height, at: place(height, direction) };
  };
  const circle = (x, y, r) => {
    ctx.beginPath();
    ctx.arc(x, y, r, 0, 2 * Math.PI);
  };

  ctx.setTransform(scale, 0, 0, scale, 0, 0);
  ctx.clearRect(0, 0, size, size);

  // The card rim, with compass directions. East is on the left because you're looking up.
  circle(middle, middle, middle - 1);
  ctx.fillStyle = color("card");
  ctx.fill();
  ctx.strokeStyle = color("line");
  ctx.lineWidth = 1;
  ctx.stroke();
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillStyle = color("ink");
  ctx.font = font(700, 16);
  ["N", "E", "S", "W"].forEach((letter, i) => {
    const angle = (i * Math.PI) / 2;
    ctx.fillText(letter, middle - (radius + 15) * Math.sin(angle), middle - (radius + 15) * Math.cos(angle) + 1);
  });

  circle(middle, middle, radius);
  ctx.fillStyle = redLight ? "#000" : color(`cloud-${cloudStep(view.cloud * 100)}`);
  ctx.fill();
  if (redLight) ctx.stroke();
  ctx.save();
  ctx.clip();

  ctx.strokeStyle = ctx.fillStyle = color("star");
  ctx.globalAlpha = 0.4 * visibility;
  ctx.beginPath();
  for (const line of stars.lines) {
    let previous;
    for (const [ra, dec] of line) {
      const point = locate(ra, dec);
      if (previous && (previous.height > 0 || point.height > 0)) {
        ctx.moveTo(...previous.at);
        ctx.lineTo(...point.at);
      }
      previous = point;
    }
  }
  ctx.stroke();

  ctx.globalAlpha = visibility;
  for (const [ra, dec, brightness] of stars.stars) {
    const { height, at } = locate(ra, dec);
    if (height < 0) continue;
    circle(...at, Math.max(0.5, (5.4 - brightness) * 0.5) * Math.max(0.7, radius / 250));
    ctx.fill();
  }

  // Planets first, so constellation names give way to them.
  const taken = [];
  const label = (text, x, y, px) => {
    const half = ctx.measureText(text).width / 2 + 4;
    const box = [x - half, y - px / 2 - 2, x + half, y + px / 2 + 2];
    const outside = Math.hypot(Math.abs(x - middle) + half, y - middle) > radius;
    const overlaps = taken.some((b) => box[0] < b[2] && box[2] > b[0] && box[1] < b[3] && box[3] > b[1]);
    if (outside || overlaps) return false;
    taken.push(box);
    ctx.fillText(text, x, y);
    return true;
  };

  ctx.globalAlpha = view.planets;
  ctx.fillStyle = color("planet");
  ctx.font = font(700, 15);
  const bodies = hour.sky.map(([name, height, direction]) => {
    const [x, y] = place(height, direction);
    const r = name === "Moon" ? 10 : 5;
    circle(x, y, r);
    ctx.fill();
    taken.push([x - r, y - r, x + r, y + r]);
    return { name, x, y, r };
  });
  for (const { name, x, y, r } of bodies) {
    const beside = r + 6 + ctx.measureText(name).width / 2;
    // Use the first spot with room: below, above, right, then left.
    [[0, r + 12], [0, -r - 12], [beside, 0], [-beside, 0]].some(([dx, dy]) => label(name, x + dx, y + dy, 15));
  }

  ctx.globalAlpha = 0.85 * visibility;
  ctx.fillStyle = color("star");
  ctx.font = font(400, 13);
  for (const [name, ra, dec] of stars.names) {
    const { height, at } = locate(ra, dec);
    if (height > 12) label(name, ...at, 13);
  }
  ctx.restore();
}

/* Controls */

function setRedLight(on) {
  document.documentElement.classList.toggle("red-light", on);
  $("red-light").setAttribute("aria-pressed", on);
  localStorage.setItem("red-light", on ? "on" : "off");
  drawDial();
}

$("red-light").onclick = () => setRedLight(!document.documentElement.classList.contains("red-light"));
$("update").onclick = updateForecast;
$("locate").onclick = useMyLocation;
$("hour").oninput = (event) => select(night, night.hours[event.target.value]);
addEventListener("resize", drawDial);
addEventListener("scroll", () => ($("tip").hidden = true), { passive: true });
setInterval(() => !$("update").disabled && showAge(), 10 * 60 * 1000);

setRedLight(localStorage.getItem("red-light") === "on");
Promise.all([fetchForecast(), fetch("sky.json").then((r) => r.json()), document.fonts.load('700 16px "National Park"')])
  .then(([forecast, sky]) => {
    stars = sky;
    show(forecast);
  })
  .catch((error) => {
    console.error(error);
    $("status").textContent = "The forecast didn’t load. Check that Airflow is running, then reload the page.";
  });
