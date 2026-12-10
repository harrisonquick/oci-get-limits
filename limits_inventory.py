"""Import the inventory CLI's collectors without changing its public filename."""

from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path


_path = Path(__file__).with_name("get-limits-service-usage.py")
_spec = spec_from_file_location("oci_limits_inventory_collector", _path)
collector = module_from_spec(_spec)
_spec.loader.exec_module(collector)

collect_manual = collector.collect_manual
MANUAL_SERVICES = collector.MANUAL_SERVICES
