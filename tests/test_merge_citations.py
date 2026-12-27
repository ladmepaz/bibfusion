"""When WoS and Scopus name the same cited work in two ways, the citations follow the row that is kept."""
import pandas as pd

from bibfusion.modules.merge_sources import merge_articles, merge_citation


def articles(*rows):
    return pd.DataFrame(rows, columns=["SR", "doi", "abstract", "ismainarticle"])


def test_the_citations_point_to_the_article_that_is_kept():
    wos = articles(["LEE A, 2025, J ONE", "10.1/m", "", "TRUE"], ["DAVCIK NS, 2021, J BUS RES", "10.1/d", "", "FALSE"],
                   ["SAME A, 2000, J", "10.1/x", "", "FALSE"], ["SAME A, 2000, J", "10.1/y", "", "FALSE"])
    scopus = articles(["DAVCIK N, 2021, J BUS RES", "https://doi.org/10.1/D", "Text", "FALSE"],
                      ["OTHER A, 2000, J", "10.1/x", "Text", "FALSE"])
    cited_wos = pd.DataFrame({"SR": "LEE A, 2025, J ONE",
                              "SR_ref": ["DAVCIK NS, 2021, J BUS RES", "SAME A, 2000, J", "BOOK B, 1990"]})
    cited_scopus = pd.DataFrame({"SR": ["LEE A, 2025, J ONE"], "SR_ref": ["DAVCIK N, 2021, J BUS RES"]})

    merged, kept = merge_articles(wos, scopus)
    citations = merge_citation(cited_wos, cited_scopus, wos, scopus, kept)
    assert sorted(citations["SR_ref"]) == ["BOOK B, 1990", "DAVCIK N, 2021, J BUS RES", "SAME A, 2000, J"]
    assert {"DAVCIK N, 2021, J BUS RES", "SAME A, 2000, J"} <= set(merged["SR"])
