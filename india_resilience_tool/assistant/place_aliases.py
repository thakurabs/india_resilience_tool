"""Common city names, nicknames and old spellings that are not IRT's published names (CHG-1286).

Reviewed by the user on 2026-12-29 (Ask IRT chat; every target checked on the published bundle that day). A name
here is never used on its own: ``find_places`` offers its places as numbered options and the user chooses (user
decision 2026-12-29: code writes the options; Ask IRT waits for the choice). The table is looked up before the
spelling matcher, so a nickname that is spelt like an unrelated place ("Kochi" and Korchi block in Gadchiroli,
"Baroda" and Barod block in Agar Malwa, "Khurda" and Hurda block in Bhilwara) offers only its own places.

Kept apart from ``utils.naming.NAME_ALIASES``, which joins the published data files to their boundaries and must not
change for user-facing names.

Each target is ``(state, district, block)``; ``block`` is None for the whole district. Keys are written in
``utils.naming.alias`` form (lower case, single spaces, no punctuation).
"""

from __future__ import annotations

from typing import Optional

Target = tuple[str, str, Optional[str]]

_AP, _KA, _KL, _MH, _TN, _UP = ("Andhra Pradesh", "Karnataka", "Kerala", "Maharashtra", "Tamil Nadu",
                                "Uttar Pradesh")

#: Name the user may write -> the published places it may mean, in the order they are offered.
CITY_ALIASES: dict[str, tuple[Target, ...]] = {
    "vizag": ((_AP, "Visakhapatanam", None), (_AP, "Visakhapatanam", "Visakhapatnam (Urban)")),
    "bombay": ((_MH, "Mumbai", None), (_MH, "Mumbai Suburban", None)),
    "navi mumbai": ((_MH, "Thane", None), (_MH, "Raigad", None), (_MH, "Raigad", "Panvel")),
    "madras": ((_TN, "Chennai", None),),
    "calcutta": (("West Bengal", "Kolkata", None),),
    "bangalore": ((_KA, "Bengaluru Urban", None), (_KA, "Bengaluru Rural", None)),
    "gurgaon": (("Haryana", "Gurugram", None), ("Haryana", "Gurugram", "Gurgaon")),
    "allahabad": ((_UP, "Prayagraj", None),),
    "trivandrum": ((_KL, "Thiruvananthapuram", None),),
    "cochin": ((_KL, "Ernakulam", None),),
    "kochi": ((_KL, "Ernakulam", None),),
    "poona": ((_MH, "Pune", None), (_MH, "Pune", "Pune City")),
    "baroda": (("Gujarat", "Vadodara", None),),
    "benares": ((_UP, "Varanasi", None),),
    "banaras": ((_UP, "Varanasi", None),),
    "mysore": ((_KA, "Mysuru", None),),
    "mangalore": ((_KA, "Dakshina Kannada", None), (_KA, "Dakshina Kannada", "Mangaluru")),
    "calicut": ((_KL, "Kozhikode", None),),
    "trichy": ((_TN, "Tiruchirappalli", None),),
    "belgaum": ((_KA, "Belagavi", None),),
    "hubli": ((_KA, "Dharwad", None), (_KA, "Dharwad", "Hubballi"), (_KA, "Dharwad", "Hubali Urban")),
    "gulbarga": ((_KA, "Kalaburagi", None),),
    "cawnpore": ((_UP, "Kanpur Nagar", None), (_UP, "Kanpur Dehat", None)),
    "vijayawada": ((_AP, "Ntr", None), (_AP, "Ntr", "Vijayawada Urban")),
    "noida": ((_UP, "Gautam Buddha Nagar", None),),
    "ooty": ((_TN, "The Nilgiris", None), (_TN, "The Nilgiris", "Udhagamandalam")),
    "panjim": (("Goa", "North Goa", None), ("Goa", "North Goa", "Tiswadi")),
    "panaji": (("Goa", "North Goa", None), ("Goa", "North Goa", "Tiswadi")),
    "gauhati": (("Assam", "Kamrup Metro", None),),
    "guwahati": (("Assam", "Kamrup Metro", None),),
    "bhubaneswar": (("Odisha", "Khordha", None), ("Odisha", "Khordha", "Bhubaneswar")),
    "khurda": (("Odisha", "Khordha", None),),
    "jubbulpore": (("Madhya Pradesh", "Jabalpur", None), ("Madhya Pradesh", "Jabalpur", "Jabalpur")),
}
