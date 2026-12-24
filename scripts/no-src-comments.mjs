import { Buffer } from 'node:buffer';
import { spawnSync } from 'node:child_process';
import { lstatSync, readFileSync, realpathSync } from 'node:fs';
import path from 'node:path';
import process from 'node:process';
import { fileURLToPath, URL } from 'node:url';
import { parseArgs, TextDecoder } from 'node:util';
import ts from 'typescript';

const scope = /(^|\/)src\/[\s\S]*\.(tsx?|jsx?|mjs|cjs|py)$/u;
const sourceEncoding = new TextDecoder('utf-8', { fatal: true });
const gitPathEncoding = new TextDecoder('utf-8', {
  fatal: true,
  ignoreBOM: true,
});
const windows = process.platform === 'win32';
const root = realpathSync.native(process.cwd());
const pythonHelper = fileURLToPath(
  new URL('./check_py_comments.py', import.meta.url),
);
const opaqueTokens = new Set([
  ts.SyntaxKind.RegularExpressionLiteral,
  ts.SyntaxKind.StringLiteral,
  ts.SyntaxKind.NoSubstitutionTemplateLiteral,
  ts.SyntaxKind.TemplateHead,
  ts.SyntaxKind.TemplateMiddle,
  ts.SyntaxKind.TemplateTail,
]);
const commentTokens = new Set([
  ts.SyntaxKind.SingleLineCommentTrivia,
  ts.SyntaxKind.MultiLineCommentTrivia,
  ts.SyntaxKind.ShebangTrivia,
]);

function scanJavaScript(file, bytes) {
  const source = sourceEncoding.decode(bytes);
  const tree = ts.createSourceFile(file, source, ts.ScriptTarget.Latest);
  const diagnostic = tree.parseDiagnostics[0];
  if (diagnostic) {
    const { line } = tree.getLineAndCharacterOfPosition(diagnostic.start);
    throw new Error(
      `TypeScript parse error TS${diagnostic.code} on line ${line + 1}`,
    );
  }

  const scanner = ts.createScanner(
    ts.ScriptTarget.Latest,
    false,
    tree.languageVariant,
  );
  const violations = [];
  let cursor = 0;

  function scanThrough(end) {
    scanner.setText(source, cursor, end - cursor);
    for (
      let token = scanner.scan();
      token !== ts.SyntaxKind.EndOfFileToken;
      token = scanner.scan()
    ) {
      if (commentTokens.has(token)) {
        const { line } = tree.getLineAndCharacterOfPosition(
          scanner.getTokenStart(),
        );
        const [snippet] = scanner
          .getTokenText()
          .split(/[\r\n\u2028\u2029]/u, 1);
        violations.push([line + 1, snippet]);
      }
    }
  }

  // The parser determines which spans can contain comment delimiters as literal data.
  function visit(node) {
    if (ts.isJsxText(node)) {
      scanThrough(node.pos);
    } else if (opaqueTokens.has(node.kind)) {
      scanThrough(node.getStart(tree));
    } else {
      ts.forEachChild(node, visit);
      return;
    }
    cursor = node.end;
  }

  visit(tree);
  scanThrough(source.length);
  return violations;
}

function run(program, args, label, input) {
  const { status, signal, error, stdout } = spawnSync(program, args, {
    cwd: root,
    input,
    maxBuffer: 64 * 1024 * 1024,
    windowsHide: true,
  });
  if (error) throw new Error(`${label} could not run (${error.code})`);
  if (status !== 0) {
    throw new Error(`${label} failed (${signal ?? `exit ${status}`})`);
  }
  return stdout;
}

function git(...args) {
  return run('git', args, `git ${args[0]}`);
}

function nulRecords(output) {
  if (output.length === 0) return [];
  // Preserve raw path bytes until the ASCII scope check excludes unrelated paths.
  const records = output.toString('latin1').split('\0');
  if (records.pop() !== '') {
    throw new Error('Git output was not NUL-terminated');
  }
  return records;
}

function decodeGitPath(file) {
  return gitPathEncoding.decode(Buffer.from(file, 'latin1'));
}

function readIndex() {
  const files = new Map();
  for (const record of nulRecords(git('ls-files', '--stage', '-z'))) {
    const tab = record.indexOf('\t');
    if (tab === -1) throw new Error('Invalid Git index record');
    const file = record.slice(tab + 1);
    if (!scope.test(file)) continue;
    const [mode, oid, stage] = record.slice(0, tab).split(' ');
    files.set(decodeGitPath(file), { mode, oid, stage });
  }
  return files;
}

function explicitPaths(positionals) {
  const files = [];
  for (const argument of positionals) {
    const file = windows ? argument.replaceAll('\\', '/') : argument;
    const normalized = path.posix.normalize(file);
    if (!scope.test(file) && !scope.test(normalized)) continue;
    if (path.isAbsolute(file) || file.split('/').includes('..')) {
      reportError(
        displayPath(file),
        new Error('expected a repository-relative path without traversal'),
      );
    } else if (scope.test(normalized)) {
      files.push(normalized);
    }
  }
  return files;
}

function workingBytes(file, allowDeletion) {
  const parts = file.split('/');
  if (
    windows &&
    parts.some((part) => part.includes(':') || /[ .]$/u.test(part))
  ) {
    throw new Error('invalid Windows path component');
  }
  const target = path.join(root, file);
  let current = root;
  for (const part of parts) {
    current = path.join(current, part);
    const entry = lstatSync(current, { throwIfNoEntry: false });
    if (!entry && allowDeletion) return undefined;
    if (!entry) throw new Error('file is missing');
    if (entry.isSymbolicLink()) {
      throw new Error('symbolic link in working-tree path');
    }
    if (current !== target && !entry.isDirectory()) {
      throw new Error('working-tree parent is not a directory');
    }
  }
  const realFile = realpathSync.native(current);
  const relative = path.relative(root, realFile).split(path.sep).join('/');
  if (
    path.isAbsolute(relative) ||
    relative.startsWith('../') ||
    !scope.test(relative)
  ) {
    throw new Error('working-tree path resolves outside source scope');
  }
  if (!lstatSync(realFile).isFile()) {
    throw new Error('working-tree path is not a regular file');
  }
  return readFileSync(realFile);
}

function sourceBytes(file, entry, options) {
  if (entry && entry.stage !== '0') throw new Error('unmerged Git index entry');
  if (entry && entry.mode !== '100644' && entry.mode !== '100755') {
    throw new Error('Git index entry is not a regular file');
  }
  if (options.staged) {
    // Deleted paths have no index entry. Use the object ID to read all other staged blobs.
    if (entry) return git('cat-file', 'blob', entry.oid);
    return undefined;
  }
  return workingBytes(file, options.all);
}

function scanPython(bytes, python) {
  let program = 'python3.12';
  let launcherArgs = [];
  if (python) {
    program = python;
  } else if (windows) {
    program = 'py';
    launcherArgs = ['-3.12'];
  }
  const output = run(
    program,
    [...launcherArgs, '-I', '-S', '-B', pythonHelper],
    'Python scanner (use --python to select the interpreter)',
    bytes,
  );
  let result;
  try {
    result = JSON.parse(sourceEncoding.decode(output));
  } catch {
    throw new Error('invalid output from the Python scanner');
  }
  if (result.error) throw new Error(result.error);
  return result.violations;
}

function displayPath(file) {
  return file.replaceAll(/[\t\r\n]/gu, (character) =>
    JSON.stringify(character).slice(1, -1),
  );
}

function argumentsFromCli() {
  let parsed;
  try {
    parsed = parseArgs({
      allowPositionals: true,
      options: {
        all: { type: 'boolean' },
        staged: { type: 'boolean' },
        python: { type: 'string' },
        help: { type: 'boolean' },
      },
    });
  } catch {
    throw new Error('invalid arguments (use --help)');
  }
  const { values, positionals } = parsed;
  if (
    (values.all && values.staged) ||
    ((values.all || values.staged) && positionals.length)
  ) {
    throw new Error('choose one of explicit paths, --all, or --staged');
  }
  return parsed;
}

function main() {
  const { values, positionals } = argumentsFromCli();
  if (values.help) {
    process.stdout.write(`Usage from the Git root: node scripts/no-src-comments.mjs [--python <executable>] [paths... | --all | --staged]
  paths...  Check explicit working-tree files. Missing in-scope files are errors.
  --all     Check tracked working-tree files. Skip tracked deletions.
  --staged  Check changed index blobs for a pre-commit hook. Skip staged deletions.
  --python  Use this Python executable. Defaults to python3.12 or py -3.12 on Windows.
`);
    return;
  }

  if (
    sourceEncoding
      .decode(git('rev-parse', '--is-inside-work-tree', '--show-prefix'))
      .trimEnd() !== 'true'
  ) {
    throw new Error('run from the Git repository root');
  }
  const explicit = explicitPaths(positionals);
  if (!values.all && !values.staged && explicit.length === 0) return;

  const index = readIndex();
  let files = explicit;
  if (values.all) files = [...index.keys()];
  if (values.staged) {
    files = nulRecords(
      git(
        'diff',
        '--cached',
        '--name-only',
        '--no-renames',
        '--ita-invisible-in-index',
        '-z',
        '--',
      ),
    )
      .filter((file) => scope.test(file))
      .map(decodeGitPath);
  }
  for (const file of [...new Set(files)].sort()) {
    checkFile(file, index.get(file), values);
  }
}

function checkFile(file, entry, options) {
  const label = displayPath(file);
  try {
    const bytes = sourceBytes(file, entry, options);
    if (!bytes) return;
    const violations = file.endsWith('.py')
      ? scanPython(bytes, options.python)
      : scanJavaScript(file, bytes);
    for (const [line, snippet] of violations) {
      process.stdout.write(`${label}:${line}: ${snippet}\n`);
    }
    if (violations.length) process.exitCode = 1;
  } catch (error) {
    reportError(label, error);
  }
}

function reportError(label, error) {
  // System errors can contain private absolute paths. The label already identifies the input.
  process.stderr.write(`${label}: ${error.code ?? error.message}\n`);
  process.exitCode = 1;
}

try {
  main();
} catch (error) {
  reportError('no-src-comments', error);
}
