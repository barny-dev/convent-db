# Haskell style

## Formatting

Use Fourmolu 0.21.0.0 with the checked-in `fourmolu.yaml`. Indentation is four
spaces. Use leading separators aligned with the opening and closing delimiters
of multiline lists, records, and import/export lists. Keep multi-item export
lists multiline; use multiline import lists when the inline form is unwieldy.
Fourmolu preserves the single-line versus multiline layout where possible and
sorts imports within existing groups.

```haskell
module ConventDB.Example
    ( Example
    , empty
    , insert
    ) where
```

## Modules and imports

Organize modules around the type or cohesive subsystem they represent. Prefer
short operation names in the module's namespace (for example `FS.readAt`),
rather than encoding module/type names again in function names. This is a
design convention, not an instruction to rearrange existing interfaces during
formatting passes.

- Use explicit module export lists.
- Use qualified imports for domain-specific and module-specific operations;
  unqualified imports of types (and explicitly named constructors when useful)
  keep type signatures and pattern matches readable.
- Use postpositive `qualified` (enabled in all Cabal components).
- Prefer descriptive aliases matching the module or its meaningful suffix.
  Disambiguate modules when necessary, e.g. `ByteString.Lazy` or `Posix.IO`.
- Import general-purpose functions, type classes and operators explicitly and
  unqualified when doing so improves readability, e.g. `unless`, `bracket`,
  `fromMaybe` and `(<&>)`. Do not qualify local or Prelude definitions.
- Keep the paired type and qualified operation imports adjacent in the same
  import group. Do not separate qualified and unqualified imports into groups.
- Use explicit constructor/field lists on unqualified imports rather than
  `(..)`, as enforced by GHC. An explicit import may contain functions or
  record selectors when required to re-export the public API from a façade
  module. Do not turn that exception into a general import convention.

```haskell
import Control.Monad (unless)
import ConventDB.FS (FS, Offset (Offset))
import ConventDB.FS qualified as FS
import Data.ByteString (ByteString)
import Data.ByteString qualified as ByteString
```

For example, the following expression identifies both subsystem operations:

```haskell
unless (ByteString.null bytes) $
    FS.writeAt fs file (Offset 0) bytes
```

HLint checks explicit-or-qualified imports, known aliases, and allowed
unqualified names for selected modules. It cannot infer all types/functions,
require an alias only on the qualified half of a split import, or verify
module design. Those are review conventions. Update the module-specific
allowlists when introducing new approved types.

## Checks

From `haskell/`, with Fourmolu **0.21.0.0** and HLint **3.10** installed:

```sh
fourmolu --mode inplace src test
fourmolu --mode check src test
hlint --ignore-suggestions src test
cabal build all --enable-tests
cabal test all --test-show-details=direct
```

The CI style job checks formatting and lint warnings separately from the six
GHC build/test jobs. The tool versions and release archive SHA-256 hashes
are pinned in the workflow. GHC treats missing explicit import/export lists
and prepositive qualified imports as errors.

For an advisory review of suggestions, run `hlint src test`. A small set of
pre-existing non-style warnings has scoped exemptions in `.hlint.yaml`.
Review lint suggestions rather than blindly applying refactorings; changes
to concurrency, exception handling, persistence, or public interfaces require
separate review.
