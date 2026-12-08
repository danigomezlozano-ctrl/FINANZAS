"""Fuentes de datos."""
from .boe_open_data import BOEOpenDataSource
from .boe_subastas import BOESavedPagesSource
from .csv_import import CSVImportSource
from .idealista_api import IdealistaAPISource
from .ine import INESource
from .market_import import MarketRefImport
from .saved_html import SavedHTMLSource

LISTING_SOURCES = {
    "csv_import": CSVImportSource,
    "saved_html": SavedHTMLSource,
    "boe_saved_pages": BOESavedPagesSource,
    "idealista_api": IdealistaAPISource,
}
REFERENCE_SOURCES = {
    "ine": INESource,
    "boe_open_data": BOEOpenDataSource,
    "market_refs": MarketRefImport,
}
