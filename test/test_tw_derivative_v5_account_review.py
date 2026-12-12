from datetime import date

import polars as pl
import pytest

from scripts.build_tw_derivative_v5_account_review import filter_entries


def test_listing_research_uses_prior_evidence_for_each_physical_generation():
    first, next_day = date(2011, 1, 3), date(2011, 1, 4)
    entries = pl.DataFrame({
        'date': [first, next_day, next_day], 'physical_contract': ['TX@g0', 'TX@g0', 'TX@g1'],
        'entry_quote': [8000.0, 8020.0, 8110.0],
    })
    listing = pl.DataFrame({'physical_contract': ['TX@g0', 'TX@g1'], 'first_observed_date': [first, next_day]})
    financial = entries.join(listing, on='physical_contract', how='left')
    selected = filter_entries(entries, listing, financial)
    assert selected.equals(entries.slice(1, 1))
    with pytest.raises(ValueError, match='no corroborated listing'):
        filter_entries(entries, listing.head(1), financial)
