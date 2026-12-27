def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'

def quote_idents(names: list[str] | tuple[str, ...]) -> str:
    return ', '.join(quote_ident(name) for name in names)
