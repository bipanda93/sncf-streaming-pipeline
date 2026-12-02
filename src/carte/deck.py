"""
Carte des perturbations -- construction du pydeck.Deck pour Streamlit.

Une gare touchée = un point, coloré par son niveau d'alerte le plus grave, de
taille croissante avec le nombre de perturbations, avec un halo discret.
Rien d'autre sur la carte : pas de trajets ni de relief.

pydeck est importé ici seulement : la logique pure reste dans geo.py.
"""
import pydeck as pdk

from src.carte.affichage import COULEURS_NIVEAUX
from src.carte.geo import NIVEAUX_ORDRE

VUE_FRANCE = {"latitude": 46.6, "longitude": 2.5, "zoom": 5.6}


def hex_vers_rgb(hexa, alpha=210):
    """'#d62728' -> [214, 39, 40, 210], le format couleur de pydeck."""
    return [int(hexa[i:i + 2], 16) for i in (1, 3, 5)] + [alpha]


def construire_deck(stations):
    """stations : DataFrame de preparer_stations (déjà filtré par niveau d'alerte)."""
    pts = stations.copy()
    # Les plus graves sont dessinées en dernier (au-dessus des autres).
    pts["ordre"] = pts["niveau"].map({n: i for i, n in enumerate(NIVEAUX_ORDRE)})
    pts = pts.sort_values("ordre", ascending=False)
    pts["rgb"] = pts["couleur"].map(hex_vers_rgb)
    pts["halo"] = pts["couleur"].map(lambda h: hex_vers_rgb(h, alpha=45))
    pts["rayon"] = 1500 + 500 * pts["nb_perturbations"].clip(upper=10)
    donnees = pts[["gare", "niveau", "nb_perturbations", "latitude", "longitude", "rgb", "halo", "rayon"]]

    halo = pdk.Layer(
        "ScatterplotLayer", data=donnees, get_position="[longitude, latitude]",
        get_fill_color="halo", get_radius="rayon * 2.2",
        radius_min_pixels=8, radius_max_pixels=22,
    )
    points = pdk.Layer(
        "ScatterplotLayer", data=donnees, get_position="[longitude, latitude]",
        get_fill_color="rgb", get_radius="rayon", radius_min_pixels=3, radius_max_pixels=10,
        pickable=True, stroked=True, get_line_color=[7, 13, 28, 255], line_width_min_pixels=1,
    )
    return pdk.Deck(
        map_style="dark",
        initial_view_state=pdk.ViewState(pitch=0, **VUE_FRANCE),
        layers=[halo, points],
        tooltip={
            "html": "<b>{gare}</b><br/>{nb_perturbations} perturbation(s) · {niveau}",
            "style": {"backgroundColor": "#0e1628", "color": "#e8ecf5", "border": "1px solid #35497a"},
        },
    )


def legende_niveaux(niveaux=NIVEAUX_ORDRE):
    """Légende HTML : un point coloré par niveau d'alerte."""
    return " · ".join(f"<span style='color:{COULEURS_NIVEAUX[n]}'>●</span> {n}" for n in niveaux)
