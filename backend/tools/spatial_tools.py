"""
Spatial tools shared by the enrichment stage now and by the agents later.

SpatialContext has two kinds of data:
  * STATIC reference data, loaded once from files: roads, facilities, water tanks (and their Phase 2 stress scores)
  * LIVE data, built up from the event stream: the sensor readings and requests received so far

Everything is measured in metres after projecting WGS-84 (lat/lon) to EPSG:32643, exactly like Phase 2.
"""
import numpy as np
import pandas as pd
import geopandas as gpd
from pyproj import Transformer
from shapely import STRtree
from shapely.geometry import Point

from backend.config import FACILITIES_GEOJSON, ROADS_GEOJSON, TANKS_CSV

METRIC_CRS = "EPSG:32643"
HOSPITAL_KINDS = ("hospital", "clinic")
SCHOOL_KINDS = ("school", "college", "university")


class PointStore:
    """Growing set of points (x, y, value) keyed by event_id. Duplicate keys are ignored, so replays are harmless."""

    def __init__(self, capacity: int = 1024):
        self.n = 0
        self.x = np.empty(capacity)
        self.y = np.empty(capacity)
        self.value = np.empty(capacity)
        self.keys: list[str] = []
        self.index: dict[str, int] = {}

    def __len__(self):
        return self.n

    def add(self, key: str, x: float, y: float, value: float = np.nan) -> bool:
        if key in self.index:
            return False
        if self.n == len(self.x):
            for name in ("x", "y", "value"):
                setattr(self, name, np.concatenate([getattr(self, name), np.empty(len(self.x))]))
        self.x[self.n], self.y[self.n], self.value[self.n] = x, y, value
        self.index[key] = self.n
        self.keys.append(key)
        self.n += 1
        return True

    def within(self, x: float, y: float, radius: float, exclude: str | None = None) -> np.ndarray:
        """Indices of stored points whose distance to (x, y) is <= radius."""
        if self.n == 0:
            return np.empty(0, dtype=int)
        d2 = (self.x[:self.n] - x) ** 2 + (self.y[:self.n] - y) ** 2
        hits = np.flatnonzero(d2 <= radius ** 2)
        if exclude is not None and exclude in self.index:
            hits = hits[hits != self.index[exclude]]
        return hits


class SpatialContext:
    def __init__(self, roads_m, facilities_m, tanks: pd.DataFrame):
        self.transformer = Transformer.from_crs("EPSG:4326", METRIC_CRS, always_xy=True)
        self._road_tree = STRtree(roads_m.geometry.values)
        self.road_count = len(roads_m)
        self._road_class = (roads_m["road_type"].astype(str).str.extract(r"([a-z_]+)")[0]
                            .fillna("unknown").to_numpy() if "road_type" in roads_m.columns
                            else np.full(len(roads_m), "unknown"))

        fx, fy = facilities_m.geometry.x.to_numpy(), facilities_m.geometry.y.to_numpy()
        kind = facilities_m["facility_type"].to_numpy()
        self._fac_all = np.column_stack([fx, fy])
        self._fac_kind = kind
        self._fac_name = (facilities_m["name"].fillna("").astype(str).to_numpy()
                          if "name" in facilities_m.columns else np.full(len(facilities_m), ""))
        self._hospitals = np.column_stack([fx, fy])[np.isin(kind, HOSPITAL_KINDS)]
        self._schools = np.column_stack([fx, fy])[np.isin(kind, SCHOOL_KINDS)]

        self.tanks = tanks.reset_index(drop=True)
        tx, ty = self.transformer.transform(self.tanks["longitude"].to_numpy(), self.tanks["latitude"].to_numpy())
        self._tank_xy = np.column_stack([tx, ty])

        self.sensors: dict[str, PointStore] = {}
        self.requests = PointStore()

    # ------------------------------------------------------------------ loading
    @classmethod
    def load(cls, roads_path=ROADS_GEOJSON, facilities_path=FACILITIES_GEOJSON, tanks_path=TANKS_CSV):
        roads = gpd.read_file(roads_path).to_crs(METRIC_CRS)
        facilities = gpd.read_file(facilities_path).to_crs(METRIC_CRS)
        return cls(roads, facilities, pd.read_csv(tanks_path))

    def load_live(self, conn) -> int:
        """Rebuild the live part from the events already stored in SQLite (used when the consumer restarts)."""
        n = 0
        for r in conn.execute("SELECT event_id, event_category, event_type, latitude, longitude, value FROM events"):
            store = self.requests if r["event_category"] != "SENSOR" else self.sensors.get(r["event_type"])
            if store is not None and r["event_id"] in store.index:
                continue                      # already known: refreshing the context only adds new events
            x, y = self.project(r["latitude"], r["longitude"])
            if r["event_category"] == "SENSOR":
                n += self.add_sensor(r["event_id"], r["event_type"], x, y, r["value"])
            else:
                n += self.add_request(r["event_id"], x, y)
        return n

    # ------------------------------------------------------------------ geometry helpers
    def project(self, lat: float, lon: float) -> tuple[float, float]:
        x, y = self.transformer.transform(lon, lat)
        return float(x), float(y)

    @staticmethod
    def _nearest(points: np.ndarray, x: float, y: float) -> float:
        return float(np.sqrt(((points[:, 0] - x) ** 2 + (points[:, 1] - y) ** 2).min()))

    # ------------------------------------------------------------------ static tools
    def nearest_hospital_m(self, x, y) -> float:
        return self._nearest(self._hospitals, x, y)

    def nearest_school_m(self, x, y) -> float:
        return self._nearest(self._schools, x, y)

    def facilities_within(self, x, y, radius: float) -> int:
        d2 = (self._fac_all[:, 0] - x) ** 2 + (self._fac_all[:, 1] - y) ** 2
        return int((d2 <= radius ** 2).sum())

    def roads_within(self, x, y, radius: float) -> int:
        """Road segments intersecting a circle (16 segments per quarter, same as GeoPandas' default in Phase 2)."""
        return int(len(self._road_tree.query(Point(x, y).buffer(radius, quad_segs=16), predicate="intersects")))

    def nearest_tank(self, x, y) -> tuple[float, dict]:
        d = np.sqrt((self._tank_xy[:, 0] - x) ** 2 + (self._tank_xy[:, 1] - y) ** 2)
        i = int(d.argmin())
        return float(d[i]), self.tanks.iloc[i].to_dict()

    def tanks_within(self, x, y, radius: float) -> list[dict]:
        """Tanks inside the radius, nearest first, each with its distance (used by the Water Agent)."""
        d = np.sqrt((self._tank_xy[:, 0] - x) ** 2 + (self._tank_xy[:, 1] - y) ** 2)
        out = []
        for i in np.flatnonzero(d <= radius):
            row = self.tanks.iloc[int(i)].to_dict()
            row["distance_m"] = float(d[i])
            out.append(row)
        return sorted(out, key=lambda r: r["distance_m"])

    def road_classes_within(self, x, y, radius: float) -> dict:
        """Number of road segments by class (residential, primary, ...) intersecting the circle."""
        idx = self._road_tree.query(Point(x, y).buffer(radius, quad_segs=16), predicate="intersects")
        classes, counts = np.unique(self._road_class[idx], return_counts=True)
        return {str(c): int(n) for c, n in sorted(zip(classes, counts), key=lambda t: -t[1])}

    def facilities_near(self, x, y, radius: float, kinds=None, limit: int = 6) -> tuple[list[dict], dict]:
        """Nearest facilities inside the radius (optionally of given kinds) and the count per kind."""
        d = np.sqrt((self._fac_all[:, 0] - x) ** 2 + (self._fac_all[:, 1] - y) ** 2)
        mask = d <= radius
        if kinds:
            mask &= np.isin(self._fac_kind, list(kinds))
        idx = np.flatnonzero(mask)
        by_kind = {str(k): int(n) for k, n in zip(*np.unique(self._fac_kind[idx], return_counts=True))}
        nearest = idx[np.argsort(d[idx])][:limit]
        return [{"name": self._fac_name[i] or "(unnamed)", "type": str(self._fac_kind[i]),
                 "distance_m": round(float(d[i]))} for i in nearest], by_kind

    def sensor_readings(self, sensor_type: str, x, y, radius: float) -> tuple[list[str], np.ndarray, np.ndarray]:
        """(ids, values, distances) of the readings of one sensor type received so far within the radius."""
        store = self.sensors.get(sensor_type)
        if store is None:
            return [], np.empty(0), np.empty(0)
        hits = store.within(x, y, radius)
        dist = np.sqrt((store.x[hits] - x) ** 2 + (store.y[hits] - y) ** 2)
        return [store.keys[i] for i in hits], store.value[hits], dist
    
    # ------------------------------------------------------------------ live tools
    def add_sensor(self, event_id: str, sensor_type: str, x: float, y: float, value: float) -> bool:
        return self.sensors.setdefault(sensor_type, PointStore()).add(event_id, x, y, float(value))

    def add_request(self, event_id: str, x: float, y: float) -> bool:
        return self.requests.add(event_id, x, y)

    def sensor_stats(self, sensor_type: str, x, y, radius: float) -> tuple[float | None, int]:
        """(mean value, number of readings) of sensors of this type received so far within the radius."""
        store = self.sensors.get(sensor_type)
        if store is None:
            return None, 0
        hits = store.within(x, y, radius)
        return (float(store.value[hits].mean()) if len(hits) else None), int(len(hits))

    def requests_within(self, x, y, radius: float, exclude: str | None = None) -> int:
        return int(len(self.requests.within(x, y, radius, exclude)))