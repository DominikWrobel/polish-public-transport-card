"""Identity helpers for independent Łódź groups."""
from .const import CONF_PROVIDER, PROVIDER_LODZ, ENTITY_UNIQUE_PREFIX

def is_lodz_group(entry):
    return entry.data.get(CONF_PROVIDER) == PROVIDER_LODZ and bool(entry.data.get('lodz_group_id') or str(entry.unique_id or '').startswith('mpk_lodz_group_'))

def hub_unique(entry):
    provider = entry.data[CONF_PROVIDER]
    return f'{ENTITY_UNIQUE_PREFIX}_{provider}_hub_{entry.entry_id}' if is_lodz_group(entry) else f'{ENTITY_UNIQUE_PREFIX}_{provider}_hub'

def stop_unique(entry, stop):
    provider = entry.data[CONF_PROVIDER]
    return f'{ENTITY_UNIQUE_PREFIX}_{provider}_{stop}_{entry.entry_id}' if is_lodz_group(entry) else f'{ENTITY_UNIQUE_PREFIX}_{provider}_{stop}'

def stop_device_key(entry, stop):
    provider = entry.data[CONF_PROVIDER]
    return f'{provider}_{stop}_{entry.entry_id}' if is_lodz_group(entry) else f'{provider}_{stop}'

def parent_device_key(entry):
    provider = entry.data[CONF_PROVIDER]
    return f'{provider}_group_{entry.entry_id}' if is_lodz_group(entry) else provider
