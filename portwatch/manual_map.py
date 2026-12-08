"""Reviewed manual PortWatch mappings for ports the strict LOCODE match cannot resolve.

Source: PortWatch_ports_database catalog, checked 2026-12-09 (portname / LOCODE / coordinates).
The PortWatch catalog uses legacy or alternative LOCODEs for these ports (e.g. "CN SGH" for
Shanghai, "IN BOM" for Nhava Sheva), or lists two rows under one LOCODE.

* ``REVIEWED_PORT_MAP``  port_code -> portid. Rows stored earlier under a *different* portid for
  these codes are superseded: the collector re-collects the required window under the reviewed
  portid, and every index filters rows by the mapped portid, so old and new series never mix.
* ``ALIASES``            port_code -> port_code whose PortWatch port already covers it. Not
  collected separately (would double count the same complex).

The PORTWATCH_PORT_MAP secret, when set, overrides entries here.
"""

REVIEWED_PORT_MAP: dict[str, str] = {
    "CNSHA": "port1188",   # Shanghai (catalog LOCODE "CN SGH"). Yangshan is a separate row (port2027), not included.
    "CNNGB": "port824",    # Ningbo ("CN NBO"). Zhoushan is a separate row (port1429), not included.
    "CNQIN": "port1069",   # Qingdao Port ("CN QDG")
    "INNSA": "port776",    # Mumbai-Jawaharlal Nehru (Nhava Sheva) ("IN BOM")
    "SGSIN": "port1201",   # Singapore. "SG SIN" is also on Serangoon Harbor (port1182) - not used.
    "MYPKG": "port960",    # Port Klang. "MY PKG" is also on Pelabuhan Sungai Udang (port892) - not used.
    "USNYC": "port815",    # New York-New Jersey (no LOCODE in catalog)
    "JPHKT": "port439",    # Hakata ("JP HTD")
}

ALIASES: dict[str, str] = {
    "USLGB": "USLAX",      # Los Angeles-Long Beach is one PortWatch port (port664), collected as USLAX
}
