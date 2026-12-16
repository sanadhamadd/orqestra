"""Supplier totals: the reference staged workload, invoice totals per supplier and currency.

Pure and offline: no provider call, no database connection. ``totals.py`` holds the
part step, the combine step and their merge; both steps return the same result type,
the merge is associative, and amounts stay exact decimal strings throughout.

``orqestra worker run --kind supplier_totals`` runs it as a built-in kind (DEC-051).
"""

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
