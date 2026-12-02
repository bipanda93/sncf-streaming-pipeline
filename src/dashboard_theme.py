"""
Thème du tableau de bord Streamlit -- même identité visuelle que le site de
documentation (gare de nuit en fond, panneaux en verre dépoli, accent jaune),
avec des panneaux bleu néon façon cockpit : bords lumineux, coins marqués,
apparition progressive des indicateurs.

L image est servie depuis src/static/gare.jpg (enableStaticServing dans
.streamlit/config.toml). Les couleurs de base sont dans le même fichier.
"""
import streamlit as st

CSS = """
<style>
/* Fond : la gare de nuit sur toute la page, fixe pendant le défilement */
.stApp {
    background:
        linear-gradient(90deg, rgba(5,9,22,.86) 0%, rgba(5,9,22,.58) 45%, rgba(5,9,22,.18) 100%),
        url("app/static/gare.jpg") center / cover no-repeat fixed;
}
header[data-testid="stHeader"] { background: transparent; }

/* Contenu en verre dépoli */
.block-container {
    background: linear-gradient(160deg, rgba(24, 64, 150, .24), rgba(8, 18, 48, .62));
    border: 1px solid rgba(100, 170, 255, .30);
    box-shadow: 0 0 34px rgba(40, 120, 255, .14), inset 0 0 40px rgba(70, 140, 255, .05);
    border-radius: 16px;
    backdrop-filter: blur(10px);
    -webkit-backdrop-filter: blur(10px);
    max-width: 1280px !important;
    padding: 2.2rem 2.6rem 3rem;
    margin: 3.2rem auto 2rem !important;
}

/* Titre et onglets */
h1 { font-weight: 700; letter-spacing: -.01em; padding-bottom: 0; }
div[data-baseweb="tab-list"] { gap: .6rem; }
button[data-baseweb="tab"][aria-selected="true"] { color: #f6d860; }
div[data-baseweb="tab-highlight"] { background-color: #f6d860; }

/* Indicateurs */
div[data-testid="stMetric"] {
    position: relative;
    background: linear-gradient(160deg, rgba(24, 64, 150, .28), rgba(8, 18, 48, .55));
    border: 1px solid rgba(100, 170, 255, .30);
    border-radius: 14px;
    box-shadow: 0 0 22px rgba(40, 120, 255, .14), inset 0 0 24px rgba(70, 140, 255, .06);
    padding: 16px 20px;
    animation: panneau-entree .7s ease-out both;
}
/* Coins marqués, comme sur un écran de contrôle */
div[data-testid="stMetric"]::before,
div[data-testid="stMetric"]::after {
    content: ""; position: absolute; width: 11px; height: 11px;
    border: 2px solid #7cc4ff; opacity: .9; pointer-events: none;
}
div[data-testid="stMetric"]::before { top: -1px; left: -1px; border-right: 0; border-bottom: 0; border-top-left-radius: 14px; }
div[data-testid="stMetric"]::after { bottom: -1px; right: -1px; border-left: 0; border-top: 0; border-bottom-right-radius: 14px; }
div[data-testid="stColumn"]:nth-child(2) div[data-testid="stMetric"] { animation-delay: .12s; }
div[data-testid="stColumn"]:nth-child(3) div[data-testid="stMetric"] { animation-delay: .24s; }
div[data-testid="stColumn"]:nth-child(4) div[data-testid="stMetric"] { animation-delay: .36s; }
@keyframes panneau-entree {
    from { opacity: 0; transform: translateY(16px) scale(.98); }
    to { opacity: 1; transform: none; }
}
@media (prefers-reduced-motion: reduce) { div[data-testid="stMetric"] { animation: none; } }
div[data-testid="stMetricValue"] { font-size: 2rem; color: #f6d860; text-shadow: 0 0 16px rgba(246, 216, 96, .35); }
div[data-testid="stMetricLabel"] { opacity: .75; }

/* Tableaux et cartes */
div[data-testid="stDataFrame"] { border-radius: 12px; overflow: hidden; }
div[data-testid="stDeckGlChart"], div[data-testid="stArrowVegaLiteChart"] {
    border-radius: 14px; overflow: hidden;
    border: 1px solid rgba(100, 170, 255, .30);
    box-shadow: 0 0 26px rgba(40, 120, 255, .16);
}
</style>
"""


def appliquer_theme():
    st.markdown(CSS, unsafe_allow_html=True)
