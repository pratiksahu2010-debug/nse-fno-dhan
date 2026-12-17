"""FYERS option-contract lot sizes, served from the cached NSE_FO master."""
from bot.universe import FO_CACHE_KEY, _parse_fo_master, load_master


def load_contract_lot_sizes(store=None):
    return load_master(FO_CACHE_KEY, _parse_fo_master, store)["lots"]
