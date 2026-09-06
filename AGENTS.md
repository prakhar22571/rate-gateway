## Code style
Write like a working backend engineer shipping to production, not
writing a tutorial or a textbook example.
- No comments that restate what the code already says (e.g. don't
  write "// increment counter" above i++). Only comment where the
  *why* isn't obvious from the code: a non-obvious algorithmic choice,
  a workaround for a library quirk, a magic number's origin.
- Don't extract a helper function, interface, or abstraction layer
  unless it's actually reused, actually needed for testing (mocking a
  boundary), or the inline version would be genuinely hard to read.
  A function called once with no test needing it stays inline.
- No speculative generality: don't add config options, interface
  methods, or parameters for cases nothing in this project calls yet.
- Prefer fewer, slightly longer functions over many tiny ones if the
  tiny ones don't have independent meaning.
- If you catch yourself about to write a comment explaining a
  function name, rename the function instead.

## Frontend conventions
React + TypeScript, functional components only.
- No state management library beyond useState/useReducer.
- No component library.
- No CSS framework.
- One page. No router unless a second page is actually added later.
- Same no-unnecessary-comments and no-premature-abstraction rules
  from Code style apply here too.