"""Adds the stargazing page to Airflow, at /stargazing/ and in the sidebar."""

from pathlib import Path

from airflow.plugins_manager import AirflowPlugin
from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

INCLUDE = Path(__file__).parents[1] / "include"

app = FastAPI()


@app.get("/forecast.json")
def forecast():
    path = INCLUDE / "reports" / "latest.json"
    if not path.exists():
        raise HTTPException(404, "No forecast yet")
    return FileResponse(path, headers={"Cache-Control": "no-store"})


app.mount("/", StaticFiles(directory=INCLUDE / "ui", html=True))


class StargazingPlugin(AirflowPlugin):
    name = "stargazing_ui"
    fastapi_apps = [{"app": app, "url_prefix": "/stargazing", "name": "Stargazing"}]
    external_views = [
        {
            "name": "Stargazing",
            "href": "/stargazing/",
            "destination": "nav",
            "url_route": "stargazing",
            "nav_top_level": True,
        }
    ]
