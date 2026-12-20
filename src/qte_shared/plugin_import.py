"""Importing a plugin file by path, under a name nothing real can collide with.

``__strategies__/`` and ``__forecasts__/`` are both git-ignored mounts of private
repositories, loaded by file path rather than installed. The two loaders differ
in what they look for and agree on this one mechanic, so it lives here.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType


def import_plugin_file(plugin_path: Path, *, directory: Path, namespace: str) -> ModuleType:
    """Import *plugin_path* as ``<namespace>.<its path below directory>``.

    The namespace keeps a plugin called ``utils.py`` from shadowing anything
    real in ``sys.modules``.
    """
    relative = plugin_path.relative_to(directory).with_suffix("")
    module_name = ".".join((namespace, *relative.parts))
    module_spec = importlib.util.spec_from_file_location(module_name, plugin_path)
    if module_spec is None or module_spec.loader is None:
        raise ImportError(f"Cannot build an import spec for {plugin_path}")
    module = importlib.util.module_from_spec(module_spec)
    sys.modules[module_name] = module
    try:
        module_spec.loader.exec_module(module)
    except Exception:
        # A half-initialised module left in sys.modules would be handed to
        # the next importer of the same path as if it had loaded cleanly.
        sys.modules.pop(module_name, None)
        raise
    return module


__all__ = ["import_plugin_file"]
