# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

import pytest
from shape_reference import translate


def test_unmapped_shape_fails():
    with pytest.raises(ValueError, match="Unmapped shape"):
        translate({"name": "future_query", "cypher": "RETURN 1"})
