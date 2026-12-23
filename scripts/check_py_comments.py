import ast
import io
import json
import sys
import tokenize


def scan(data):
    data = data.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    encoding, _ = tokenize.detect_encoding(io.BytesIO(data).readline)
    source = data.decode(encoding)
    tree = ast.parse(source)
    violations = []
    for token in tokenize.tokenize(io.BytesIO(data).readline):
        if token.type == tokenize.COMMENT:
            line, column = token.start
            byte_column = len(token.line[:column].encode("utf-8"))
            violations.append((line, byte_column, token.string))

    lines = source.split("\n")
    for node in ast.walk(tree):
        if not isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if ast.get_docstring(node, clean=False) is None:
            continue
        value = node.body[0].value
        end = value.end_col_offset if value.end_lineno == value.lineno else None
        line = lines[value.lineno - 1].encode("utf-8")
        snippet = line[value.col_offset : end].decode("utf-8")
        violations.append((value.lineno, value.col_offset, snippet))
    return [(line, snippet) for line, _, snippet in sorted(violations)]


def main():
    try:
        result = {"violations": scan(sys.stdin.buffer.read())}
    except SyntaxError as error:
        location = f" on line {error.lineno}" if error.lineno else ""
        result = {"error": f"Python syntax or source encoding error{location}"}
    except (UnicodeError, LookupError, tokenize.TokenError) as error:
        result = {
            "error": f"Python source decoding or tokenization failed ({type(error).__name__})"
        }
    sys.stdout.write(json.dumps(result, ensure_ascii=True) + "\n")


if __name__ == "__main__":
    main()
