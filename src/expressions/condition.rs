//! ConditionExpression and FilterExpression parsing and evaluation.
//!
//! Both use identical syntax: comparisons, functions, BETWEEN, IN, AND/OR/NOT.

use crate::expressions::tokenizer::{
    Token, TokenSpan, TokenStream, check_redundant_parens, tokenize, tokenizer_syntax_error,
};
use crate::expressions::{
    PathElement, TrackedExpressionAttributes, resolve_path, resolve_path_elements,
};
use crate::types::AttributeValue;
use std::collections::HashMap;

/// Parsed condition expression AST.
#[derive(Debug, Clone)]
pub enum ConditionExpr {
    /// `path comparator operand`
    Comparison {
        left: Operand,
        op: CompOp,
        right: Operand,
    },
    /// `operand BETWEEN lo AND hi`
    Between {
        operand: Operand,
        lo: Operand,
        hi: Operand,
    },
    /// `operand IN (val1, val2, ...)`
    In {
        operand: Operand,
        values: Vec<Operand>,
    },
    /// `attribute_exists(path)`
    AttributeExists(Vec<PathElement>),
    /// `attribute_not_exists(path)`
    AttributeNotExists(Vec<PathElement>),
    /// `attribute_type(path, :type_val)`
    AttributeType(Vec<PathElement>, Operand),
    /// `begins_with(path, operand)`
    BeginsWith(Operand, Operand),
    /// `contains(path, operand)`
    Contains(Operand, Operand),
    /// `size(path)`: used as operand in comparisons, handled specially
    /// This is actually an operand, not standalone. We handle `size()` as an Operand variant.

    /// `expr AND expr`
    And(Box<ConditionExpr>, Box<ConditionExpr>),
    /// `expr OR expr`
    Or(Box<ConditionExpr>, Box<ConditionExpr>),
    /// `NOT expr`
    Not(Box<ConditionExpr>),
}

/// Comparison operators.
#[derive(Debug, Clone, PartialEq)]
pub enum CompOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CompOp {
    /// The operator as an expression writes it, which is how DynamoDB names
    /// it in an error.
    fn symbol(&self) -> &'static str {
        match self {
            CompOp::Eq => "=",
            CompOp::Ne => "<>",
            CompOp::Lt => "<",
            CompOp::Le => "<=",
            CompOp::Gt => ">",
            CompOp::Ge => ">=",
        }
    }
}

/// An operand in an expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Operand {
    /// A document path (e.g., `attr`, `a.b[0].c`, `#name.sub`)
    Path(Vec<PathElement>),
    /// A value reference (`:val`)
    ValueRef(String),
    /// `size(path)` function used as an operand
    Size(Vec<PathElement>),
}

/// Parse a condition/filter expression string.
///
/// Errors returned are the raw error text without the "Invalid FilterExpression: " etc.
/// prefix: callers must add the appropriate prefix for their expression type.
pub fn parse(expr: &str) -> Result<ConditionExpr, String> {
    super::check_expression_size(expr)?;
    let tokens = tokenize(expr).map_err(|e| tokenizer_syntax_error(expr, &e))?;
    check_redundant_parens(&tokens)?;
    let parsed = parse_tokens(expr, tokens)?;
    if let Err(over) = check_limits(&parsed) {
        // Until this check has passed, nothing bounds how deep the tree is.
        dismantle(parsed);
        return Err(over);
    }
    Ok(parsed)
}

/// Read a SearchVectors `SearchConditionExpression` as [`parse`] reads a
/// condition, with two differences. A reserved word used as a name is read
/// as a name, and no limit is applied to the operators or to an `IN`'s
/// operands. SearchVectors reports those faults itself, the first in the
/// order the expression is written, and counts the operators in full: 301
/// `NOT`s before a comparison are `operator count: 302` there (captured in
/// eu-west-2 and us-west-2, 2 December 2026). A syntax error is reported
/// whatever is written before it, a reserved word or an undefined value
/// included (captured in eu-west-2 and us-west-2, 3 December 2026). Any
/// other expression that can't be read gets the answer [`parse`] gives it:
/// an unknown function is not a syntax error, so a reserved word written
/// before one is still the fault reported (captured on the same day).
///
/// Nothing bounds the depth of what comes back, so a caller that refuses it
/// takes it apart with [`dismantle`].
pub(crate) fn parse_search_condition(expr: &str) -> Result<ConditionExpr, String> {
    super::check_expression_size(expr)?;
    let tokens = tokenize(expr).map_err(|e| tokenizer_syntax_error(expr, &e))?;
    check_redundant_parens(&tokens)?;
    let mut stream = TokenStream::new(tokens).with_reserved_words_as_names();
    parse_stream(expr, &mut stream).map_err(|lenient| {
        if lenient.starts_with("Syntax error; ") {
            return lenient;
        }
        match parse(expr) {
            Ok(parsed) => {
                dismantle(parsed);
                lenient
            }
            Err(e) => e,
        }
    })
}

/// Run `visit` on every comparison and function of a condition in the order
/// they were written, stopping at the first error. The ANDs, ORs and NOTs
/// between them are walked through a list, not by one call per level.
fn try_each_term<'a>(
    expr: &'a ConditionExpr,
    mut visit: impl FnMut(&'a ConditionExpr) -> Result<(), String>,
) -> Result<(), String> {
    let mut pending = vec![expr];
    while let Some(node) = pending.pop() {
        match node {
            ConditionExpr::And(left, right) | ConditionExpr::Or(left, right) => {
                pending.push(right);
                pending.push(left);
            }
            ConditionExpr::Not(inner) => pending.push(inner),
            term => visit(term)?,
        }
    }
    Ok(())
}

/// How many operators and functions one expression may hold. DynamoDB
/// refuses an expression with more as `operator count: 301`, the count it
/// had reached when it stopped.
const MAX_OPERATORS: usize = 300;

/// How many operands an IN may take.
const MAX_IN_OPERANDS: usize = 100;

/// Refuse an expression with more than [`MAX_OPERATORS`] operators or an IN
/// with more than [`MAX_IN_OPERANDS`] operands, whichever is met first as the
/// expression is read.
///
/// AND, OR, NOT, a comparison, BETWEEN, IN and a function call each count as
/// one operator, so an IN counts one however many operands it has.
///
/// Captured on DynamoDB in eu-west-2, 2026-11-29: a Scan FilterExpression of
/// `#a = :v` comparisons joined by AND runs with 150 of them (299 operators)
/// and is refused with 151 (301), and both answers are the same when the last
/// comparison is an IN of 100 operands instead; and a Query FilterExpression
/// whose IN has 101 operands is refused. The rest is from DynamoDB's
/// documentation, which gives both limits for an expression and names what
/// counts as an operator: that exactly 300 run, what NOT, OR, BETWEEN and
/// each function count, and both limits on every other operation that reads
/// a condition.
///
/// The documentation gives the 300 for an UpdateExpression too. Dynoxide
/// doesn't apply it to one: only a condition comes through here.
fn check_limits(expr: &ConditionExpr) -> Result<(), String> {
    fn count(operators: &mut usize) -> Result<(), String> {
        *operators += 1;
        if *operators > MAX_OPERATORS {
            return Err(format!(
                "The expression contains too many operators; operator count: {operators}"
            ));
        }
        Ok(())
    }
    fn operand(operand: &Operand, operators: &mut usize) -> Result<(), String> {
        match operand {
            Operand::Size(_) => count(operators),
            Operand::Path(_) | Operand::ValueRef(_) => Ok(()),
        }
    }
    fn term(expr: &ConditionExpr, operators: &mut usize) -> Result<(), String> {
        match expr {
            ConditionExpr::Comparison { left, right, .. } => {
                operand(left, operators)?;
                count(operators)?;
                operand(right, operators)
            }
            ConditionExpr::Between { operand: o, lo, hi } => {
                operand(o, operators)?;
                count(operators)?;
                operand(lo, operators)?;
                operand(hi, operators)
            }
            ConditionExpr::In { operand: o, values } => {
                operand(o, operators)?;
                count(operators)?;
                if values.len() > MAX_IN_OPERANDS {
                    return Err(format!(
                        "The IN operator is provided with too many operands; number of operands: {}",
                        values.len()
                    ));
                }
                values.iter().try_for_each(|v| operand(v, operators))
            }
            ConditionExpr::AttributeExists(_) | ConditionExpr::AttributeNotExists(_) => {
                count(operators)
            }
            ConditionExpr::AttributeType(_, o) => {
                count(operators)?;
                operand(o, operators)
            }
            ConditionExpr::BeginsWith(a, b) | ConditionExpr::Contains(a, b) => {
                count(operators)?;
                operand(a, operators)?;
                operand(b, operators)
            }
            // Counted by the caller, which walks them.
            ConditionExpr::And(..) | ConditionExpr::Or(..) | ConditionExpr::Not(_) => Ok(()),
        }
    }

    // The expression is read left to right through a list of what is still
    // to come, so an expression too deep to walk by recursion is refused like
    // any other with too many operators.
    enum Next<'a> {
        Read(&'a ConditionExpr),
        CountOperator,
    }
    let mut operators = 0;
    let mut pending = vec![Next::Read(expr)];
    while let Some(next) = pending.pop() {
        match next {
            Next::CountOperator => count(&mut operators)?,
            Next::Read(ConditionExpr::And(left, right) | ConditionExpr::Or(left, right)) => {
                pending.push(Next::Read(right));
                pending.push(Next::CountOperator);
                pending.push(Next::Read(left));
            }
            Next::Read(ConditionExpr::Not(inner)) => {
                count(&mut operators)?;
                pending.push(Next::Read(inner));
            }
            Next::Read(other) => term(other, &mut operators)?,
        }
    }
    Ok(())
}

/// Parse a condition that is either the caller's own expression
/// (`generated` false, read by [`parse`]) or text Dynoxide wrote from a legacy
/// condition: `ScanFilter`, `QueryFilter` or `Expected`.
///
/// The limits on an expression belong to what a caller writes. A legacy
/// condition is not an expression in DynamoDB, which runs a `ScanFilter` IN
/// with 27,500 values (captured on DynamoDB in eu-west-2, 2026-11-29), so the
/// text standing in for one is read without them.
pub(crate) fn parse_text(expr: &str, generated: bool) -> Result<ConditionExpr, String> {
    if !generated {
        return parse(expr);
    }
    let tokens = tokenize(expr).map_err(|e| tokenizer_syntax_error(expr, &e))?;
    parse_tokens(expr, tokens)
}

/// What DynamoDB says of a KeyConditionExpression that the general expression
/// grammar either cannot read or reads as something a key condition may not
/// hold. The caller adds the `Invalid KeyConditionExpression: ` prefix. Size,
/// redundant parentheses and everything that needs the expression's values or
/// the key schema are left to the caller.
///
/// KeyConditionExpression is read with the same grammar before its own rules
/// apply, so its parser asks here when it fails:
///
/// - text that breaks the grammar is its `Syntax error; token: ..., near:
///   ...` or an unknown function name, wherever in the text it is;
/// - otherwise the first thing in the text, reading left to right, that a key
///   condition may not hold: a reserved word used as a name, which comes
///   ahead of the rule on nested attributes (`data.foo = :v`); `size()`,
///   which is a nested operation; or one of OR, NOT, `<>`, IN and the
///   functions other than `begins_with`, which are operators a key condition
///   cannot use.
///
/// The reserved word, `size(pk) = :n`, `sk <> :s`, OR, `attribute_type` and
/// `contains` were captured on DynamoDB in eu-west-2, 2026-11-29, each as the
/// only fault in its expression. NOT, IN and the two existence functions are
/// inferred from those. So is the order when an expression holds more than
/// one of them: the first in the text is the one the key condition's own
/// parser stopped on before these messages were DynamoDB's, and that is kept.
///
/// The grammar is applied without operands in parentheses (see
/// [`TokenStream::without_parenthesised_operands`]).
pub(crate) fn key_condition_fault(expr: &str) -> Option<String> {
    /// What the token at `at` is, if a key condition may not hold it.
    fn fault_at(tokens: &[(Token, TokenSpan)], at: usize) -> Option<&'static str> {
        const NESTED_OPERATION: &str = "KeyConditionExpressions cannot contain nested operations";
        const OTHER_OPERATOR: &str = "Invalid operator used in KeyConditionExpression";
        match &tokens[at].0 {
            Token::Ne | Token::Or | Token::Not | Token::In => Some(OTHER_OPERATOR),
            Token::Identifier(name) if matches!(tokens.get(at + 1), Some((Token::LParen, _))) => {
                // A function whose name is not in lower case is left to the
                // key condition's own parser, which reported it before
                // these messages were DynamoDB's (see `wrongly_cased_function`).
                match name.as_str() {
                    "size" => Some(NESTED_OPERATION),
                    "attribute_exists" | "attribute_not_exists" | "attribute_type" | "contains" => {
                        Some(OTHER_OPERATOR)
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    let tokens = match tokenize(expr) {
        Ok(tokens) => tokens,
        Err(e) => return Some(tokenizer_syntax_error(expr, &e)),
    };
    let first_fault_before = |end: usize| {
        (0..end.min(tokens.len()))
            .find_map(|at| fault_at(&tokens, at))
            .map(str::to_string)
    };
    let mut stream = TokenStream::new(tokens.clone()).without_parenthesised_operands();
    match parse_stream(expr, &mut stream) {
        Ok(parsed) => {
            // No limit has been applied to this text, so the tree is taken
            // apart through a list.
            dismantle(parsed);
            first_fault_before(tokens.len())
        }
        Err(e) if e.starts_with("Syntax error; ") || e.starts_with("Invalid function name;") => {
            Some(e)
        }
        // The stream is left on the reserved word.
        Err(e) if e.starts_with("Attribute name is a reserved keyword;") => {
            first_fault_before(stream.pos()).or(Some(e))
        }
        Err(_) => None,
    }
}

fn parse_tokens(expr: &str, tokens: Vec<(Token, TokenSpan)>) -> Result<ConditionExpr, String> {
    parse_stream(expr, &mut TokenStream::new(tokens))
}

/// Read the whole of `stream` as one condition. On a failure the stream is
/// left on the token that caused it.
fn parse_stream(expr: &str, stream: &mut TokenStream) -> Result<ConditionExpr, String> {
    // Every grammar failure below leaves the stream on the token it stopped at
    // and says "Expected ..."; that becomes DynamoDB's token and near window.
    // Other failures (reserved words, unknown functions) pass through as they
    // are.
    let result = parse_condition(stream).map_err(|e| {
        if e.starts_with("Expected ") {
            stream.syntax_error(expr)
        } else {
            e
        }
    })?;
    if !stream.at_end() {
        dismantle(result);
        return Err(stream.syntax_error(expr));
    }
    Ok(result)
}

/// Evaluate a condition expression against an item, using a `TrackedExpressionAttributes`
/// to resolve and track which names/values are referenced.
pub fn evaluate(
    expr: &ConditionExpr,
    item: &HashMap<String, AttributeValue>,
    tracker: &TrackedExpressionAttributes,
) -> Result<bool, String> {
    // This function calls itself once per level of AND, OR and NOT, and an
    // expression of 300 operators can be 300 levels deep, so it holds nothing
    // but the level: the comparisons and functions are evaluated in
    // `evaluate_term`, which is kept out of line so that its working space
    // isn't paid for at every level.
    match expr {
        ConditionExpr::And(left, right) => {
            if !evaluate(left, item, tracker)? {
                return Ok(false); // short-circuit
            }
            evaluate(right, item, tracker)
        }
        ConditionExpr::Or(left, right) => {
            if evaluate(left, item, tracker)? {
                return Ok(true); // short-circuit
            }
            evaluate(right, item, tracker)
        }
        ConditionExpr::Not(inner) => Ok(!evaluate(inner, item, tracker)?),
        term => evaluate_term(term, item, tracker),
    }
}

/// Evaluate one comparison or function against an item.
#[inline(never)]
fn evaluate_term(
    expr: &ConditionExpr,
    item: &HashMap<String, AttributeValue>,
    tracker: &TrackedExpressionAttributes,
) -> Result<bool, String> {
    match expr {
        ConditionExpr::Comparison { left, op, right } => {
            let lv = resolve_operand(left, item, tracker)?;
            let rv = resolve_operand(right, item, tracker)?;
            match (lv, rv) {
                (Some(l), Some(r)) => Ok(compare_values(&l, op, &r)),
                // When either operand is missing (attribute doesn't exist):
                // - <> (not-equals) returns true: a missing value is not equal to anything
                // - All other comparisons return false: a missing value can't be
                //   compared for equality, ordering, etc.
                _ => Ok(matches!(op, CompOp::Ne)),
            }
        }

        ConditionExpr::Between { operand, lo, hi } => {
            let val = resolve_operand(operand, item, tracker)?;
            let lo_val = resolve_operand(lo, item, tracker)?;
            let hi_val = resolve_operand(hi, item, tracker)?;
            match (val, lo_val, hi_val) {
                (Some(v), Some(l), Some(h)) => {
                    Ok(compare_values(&v, &CompOp::Ge, &l) && compare_values(&v, &CompOp::Le, &h))
                }
                _ => Ok(false),
            }
        }

        ConditionExpr::In { operand, values } => {
            let Some(v) = resolve_operand(operand, item, tracker)? else {
                return Ok(false);
            };
            // Only a legacy filter's list can be longer than an expression's
            // own limit, and it may hold tens of thousands of values. This
            // runs once for each item read, so the names of such a list are
            // looked up once for the request.
            if values.len() > MAX_IN_OPERANDS
                && let Some(found) =
                    tracker.any_listed_value(values, |c| compare_values(&v, &CompOp::Eq, c))
            {
                return Ok(found);
            }
            for candidate in values {
                let found = match candidate {
                    // A value is compared where it is, not copied first.
                    Operand::ValueRef(name) => {
                        compare_values(&v, &CompOp::Eq, tracker.resolve_value(name)?)
                    }
                    Operand::Path(_) | Operand::Size(_) => {
                        resolve_operand(candidate, item, tracker)?
                            .is_some_and(|c| compare_values(&v, &CompOp::Eq, &c))
                    }
                };
                if found {
                    return Ok(true);
                }
            }
            Ok(false)
        }

        ConditionExpr::AttributeExists(path) => {
            let resolved = resolve_path_elements(path, tracker)?;
            Ok(resolve_path(item, &resolved).is_some())
        }

        ConditionExpr::AttributeNotExists(path) => {
            let resolved = resolve_path_elements(path, tracker)?;
            Ok(resolve_path(item, &resolved).is_none())
        }

        ConditionExpr::AttributeType(path, type_operand) => {
            let resolved = resolve_path_elements(path, tracker)?;
            let val = resolve_path(item, &resolved);
            let type_val = resolve_operand(type_operand, item, tracker)?;
            match (val, type_val) {
                (Some(v), Some(AttributeValue::S(type_name))) => Ok(v.type_name() == type_name),
                _ => Ok(false),
            }
        }

        ConditionExpr::BeginsWith(path_op, prefix_op) => {
            let val = resolve_operand(path_op, item, tracker)?;
            let prefix = resolve_operand(prefix_op, item, tracker)?;
            match (val, prefix) {
                (Some(AttributeValue::S(s)), Some(AttributeValue::S(p))) => Ok(s.starts_with(&p)),
                (Some(AttributeValue::B(b)), Some(AttributeValue::B(p))) => Ok(b.starts_with(&p)),
                _ => Ok(false),
            }
        }

        ConditionExpr::Contains(path_op, search_op) => {
            let val = resolve_operand(path_op, item, tracker)?;
            let search = resolve_operand(search_op, item, tracker)?;
            match (val, search) {
                (Some(AttributeValue::S(s)), Some(AttributeValue::S(sub))) => Ok(s.contains(&sub)),
                (Some(AttributeValue::B(b)), Some(AttributeValue::B(sub))) => {
                    Ok(sub.is_empty() || b.windows(sub.len()).any(|w| w == sub.as_slice()))
                }
                (Some(AttributeValue::SS(set)), Some(AttributeValue::S(elem))) => {
                    Ok(set.contains(&elem))
                }
                (Some(AttributeValue::NS(set)), Some(AttributeValue::N(elem))) => {
                    // One DynamoDB number has many spellings, and a rules file
                    // written by hand supplies whichever one the author typed.
                    // Comparing the text meant a set holding `1.0` did not
                    // contain `1`, so a rule that should have matched did not,
                    // and the value it was there to remove stayed put.
                    let wanted = crate::types::normalize_dynamo_number(&elem);
                    Ok(set
                        .iter()
                        .any(|member| crate::types::normalize_dynamo_number(member) == wanted))
                }
                (Some(AttributeValue::BS(set)), Some(AttributeValue::B(elem))) => {
                    Ok(set.contains(&elem))
                }
                (Some(AttributeValue::L(list)), Some(search_val)) => Ok(list
                    .iter()
                    .any(|v| compare_values(v, &CompOp::Eq, &search_val))),
                _ => Ok(false),
            }
        }

        ConditionExpr::And(..) | ConditionExpr::Or(..) | ConditionExpr::Not(_) => {
            evaluate(expr, item, tracker)
        }
    }
}

// ---------------------------------------------------------------------------
// Parser (precedence: OR < AND < NOT < comparison)
// ---------------------------------------------------------------------------

/// What the reader has open while it reads the next term of a condition.
enum Open {
    /// A `(`, waiting for its `)`.
    Paren,
    /// A `NOT`, waiting for the term it negates.
    Not,
    /// `left AND`, waiting for its right-hand side.
    And(ConditionExpr),
    /// `left OR`, waiting for its right-hand side.
    Or(ConditionExpr),
}

/// Read a whole condition: terms joined by AND and OR, each of them a
/// comparison or a function, negated or parenthesised any number of times.
///
/// What is open is kept in a list rather than in one call per level, so the
/// stack this uses doesn't grow with how deeply the text nests. Tokens are
/// taken in the order a recursive descent takes them, so a failure leaves the
/// stream on the same token.
fn parse_condition(stream: &mut TokenStream) -> Result<ConditionExpr, String> {
    let mut open: Vec<Open> = Vec::new();
    let parsed = parse_condition_with(stream, &mut open);
    // What was read before a failure can itself be deep; take it apart here.
    for unfinished in open {
        if let Open::And(left) | Open::Or(left) = unfinished {
            dismantle(left);
        }
    }
    parsed
}

fn parse_condition_with(
    stream: &mut TokenStream,
    open: &mut Vec<Open>,
) -> Result<ConditionExpr, String> {
    loop {
        // A term starts with any number of NOTs and opening parentheses.
        loop {
            if matches!(stream.peek(), Some(Token::Not)) {
                stream.next();
                open.push(Open::Not);
            } else if matches!(stream.peek(), Some(Token::LParen))
                && !parenthesised_operand_starts_comparison(stream)
            {
                stream.next();
                open.push(Open::Paren);
            } else {
                break;
            }
        }
        let mut expr = parse_comparison_or_function(stream)?;

        // Close everything the term completes, innermost first, until an AND
        // or an OR asks for another term.
        loop {
            while matches!(open.last(), Some(Open::Not)) {
                open.pop();
                expr = ConditionExpr::Not(Box::new(expr));
            }
            if matches!(open.last(), Some(Open::And(_)))
                && let Some(Open::And(left)) = open.pop()
            {
                expr = ConditionExpr::And(Box::new(left), Box::new(expr));
            }
            if matches!(stream.peek(), Some(Token::And)) {
                stream.next();
                open.push(Open::And(expr));
                break;
            }
            if matches!(open.last(), Some(Open::Or(_)))
                && let Some(Open::Or(left)) = open.pop()
            {
                expr = ConditionExpr::Or(Box::new(left), Box::new(expr));
            }
            if matches!(stream.peek(), Some(Token::Or)) {
                stream.next();
                open.push(Open::Or(expr));
                break;
            }
            match open.last() {
                None => return Ok(expr),
                Some(Open::Paren) => {
                    if let Err(e) = stream.expect(&Token::RParen) {
                        dismantle(expr);
                        return Err(e);
                    }
                    open.pop();
                }
                // A NOT, an AND or an OR on top was closed above.
                Some(Open::Not | Open::And(_) | Open::Or(_)) => {
                    unreachable!("an operator is closed before what encloses it")
                }
            }
        }
    }
}

/// Drop a condition without one call per level. Until the operator limit has
/// been applied to it, a condition is as deep as its text made it, and the
/// drop the compiler writes for a boxed tree calls itself once per level.
pub(crate) fn dismantle(expr: ConditionExpr) {
    let mut pending = vec![expr];
    while let Some(node) = pending.pop() {
        match node {
            ConditionExpr::And(left, right) | ConditionExpr::Or(left, right) => {
                pending.push(*left);
                pending.push(*right);
            }
            ConditionExpr::Not(inner) => pending.push(*inner),
            _ => {}
        }
    }
}

/// Whether the parenthesis the stream is on opens an operand, as in
/// `(size(a)) = :v`, rather than a condition, as in `(a = :v)`. It is an
/// operand when one closes it and a comparison follows; anything else is read
/// as a condition, errors included. The stream is left where it was.
fn parenthesised_operand_starts_comparison(stream: &mut TokenStream) -> bool {
    let saved = stream.pos();
    let starts_comparison = parse_operand(stream).is_ok()
        && matches!(
            stream.peek(),
            Some(
                Token::Eq
                    | Token::Ne
                    | Token::Lt
                    | Token::Le
                    | Token::Gt
                    | Token::Ge
                    | Token::Between
                    | Token::In
            )
        );
    stream.set_pos(saved);
    starts_comparison
}

/// Read one comparison, BETWEEN, IN or function call.
fn parse_comparison_or_function(stream: &mut TokenStream) -> Result<ConditionExpr, String> {
    // Check for function calls. A function's name is read here in any case,
    // as it always has been, and one not written in lower case is refused
    // later (see [`wrongly_cased_function`]).
    if let Some(Token::Identifier(name)) = stream.peek() {
        let name_owned = name.clone();
        let func_name = name_owned.to_ascii_lowercase();

        // If the next token after the identifier is '(', this is a function call
        let is_function_call = {
            let saved = stream.pos();
            stream.next(); // consume identifier
            let is_lparen = matches!(stream.peek(), Some(Token::LParen));
            stream.set_pos(saved); // restore position
            is_lparen
        };

        if is_function_call {
            // Known condition-level functions (return bool, valid as primary expression)
            match func_name.as_str() {
                "attribute_exists" => {
                    stream.next();
                    stream.expect(&Token::LParen)?;
                    let path = if name_owned == "attribute_exists" {
                        parse_attribute_exists_argument(stream)?
                    } else {
                        parse_path_argument(stream)?
                    };
                    expect_function_close(stream)?;
                    return Ok(ConditionExpr::AttributeExists(path));
                }
                "attribute_not_exists" => {
                    stream.next();
                    stream.expect(&Token::LParen)?;
                    let path = parse_path_argument(stream)?;
                    expect_function_close(stream)?;
                    return Ok(ConditionExpr::AttributeNotExists(path));
                }
                "attribute_type" => {
                    stream.next();
                    stream.expect(&Token::LParen)?;
                    let path = parse_path_argument(stream)?;
                    stream.expect(&Token::Comma)?;
                    let type_val = parse_operand(stream)?;
                    expect_function_close(stream)?;
                    return Ok(ConditionExpr::AttributeType(path, type_val));
                }
                "begins_with" => {
                    stream.next();
                    stream.expect(&Token::LParen)?;
                    let path_op = parse_operand(stream)?;
                    stream.expect(&Token::Comma)?;
                    let prefix_op = parse_operand(stream)?;
                    expect_function_close(stream)?;
                    return Ok(ConditionExpr::BeginsWith(path_op, prefix_op));
                }
                "contains" => {
                    stream.next();
                    stream.expect(&Token::LParen)?;
                    let path_op = parse_operand(stream)?;
                    stream.expect(&Token::Comma)?;
                    let search_op = parse_operand(stream)?;
                    expect_function_close(stream)?;
                    return Ok(ConditionExpr::Contains(path_op, search_op));
                }
                "size" => {
                    // size() is an operand-level function, not a condition-level function.
                    // Fall through to comparison parsing where parse_operand handles it.
                }
                _ => {
                    // Unknown function name
                    return Err(format!("Invalid function name; function: {}", name_owned));
                }
            }
        } else {
            // Not a function call: fall through to comparison parsing.
            // Reserved keyword check happens in parse_raw_path.
        }
    }

    // Comparison: operand op operand, or operand BETWEEN, or operand IN
    let left = parse_operand(stream)?;

    match stream.peek() {
        Some(Token::Eq) => {
            stream.next();
            let right = parse_operand(stream)?;
            Ok(ConditionExpr::Comparison {
                left,
                op: CompOp::Eq,
                right,
            })
        }
        Some(Token::Ne) => {
            stream.next();
            let right = parse_operand(stream)?;
            Ok(ConditionExpr::Comparison {
                left,
                op: CompOp::Ne,
                right,
            })
        }
        Some(Token::Lt) => {
            stream.next();
            let right = parse_operand(stream)?;
            Ok(ConditionExpr::Comparison {
                left,
                op: CompOp::Lt,
                right,
            })
        }
        Some(Token::Le) => {
            stream.next();
            let right = parse_operand(stream)?;
            Ok(ConditionExpr::Comparison {
                left,
                op: CompOp::Le,
                right,
            })
        }
        Some(Token::Gt) => {
            stream.next();
            let right = parse_operand(stream)?;
            Ok(ConditionExpr::Comparison {
                left,
                op: CompOp::Gt,
                right,
            })
        }
        Some(Token::Ge) => {
            stream.next();
            let right = parse_operand(stream)?;
            Ok(ConditionExpr::Comparison {
                left,
                op: CompOp::Ge,
                right,
            })
        }
        Some(Token::Between) => {
            stream.next();
            let lo = parse_operand(stream)?;
            stream.expect(&Token::And)?;
            let hi = parse_operand(stream)?;
            Ok(ConditionExpr::Between {
                operand: left,
                lo,
                hi,
            })
        }
        Some(Token::In) => {
            stream.next();
            stream.expect(&Token::LParen)?;
            let mut values = vec![parse_operand(stream)?];
            while matches!(stream.peek(), Some(Token::Comma)) {
                stream.next();
                values.push(parse_operand(stream)?);
            }
            stream.expect(&Token::RParen)?;
            Ok(ConditionExpr::In {
                operand: left,
                values,
            })
        }
        _ => Err("Expected comparison operator, BETWEEN, or IN".to_string()),
    }
}

/// Close a function's argument list. DynamoDB reads the arguments as a list,
/// so a trailing comma fails where it expects one more operand, at the `)`:
/// `attribute_exists(pk,)` is `token: ")", near: ",)"`.
fn expect_function_close(stream: &mut TokenStream) -> Result<(), String> {
    if matches!(stream.peek(), Some(Token::Comma))
        && matches!(stream.peek_at(1), Some(Token::RParen))
    {
        stream.next();
        return Err("Expected operand, got )".to_string());
    }
    stream.expect(&Token::RParen)
}

/// The path argument of `attribute_exists`. A run of `(` that ends the text is
/// read as opening the argument, so `attribute_exists((` runs out of input
/// inside the second parenthesis: `token: "<EOF>", near: "("` (captured in a
/// ConditionExpression on PutItem and on a transaction's Put, on DynamoDB in
/// eu-west-2, 2026-11-29). Any other `(` there is the syntax error at that `(`
/// it always was, as it is in every other function's path argument (see
/// [`parse_path_argument`]): nothing else of the kind was captured.
fn parse_attribute_exists_argument(stream: &mut TokenStream) -> Result<Vec<PathElement>, String> {
    let parens = skip_open_parens(stream, |after| after[0].is_none());
    let path = parse_raw_path(stream)?;
    expect_close_parens(stream, parens)?;
    Ok(path)
}

/// A function's path argument, which may not stand in parentheses: a `(`
/// there is a syntax error at that `(`.
fn parse_path_argument(stream: &mut TokenStream) -> Result<Vec<PathElement>, String> {
    parse_raw_path(stream)
}

/// Step over a run of `(` and say how many there were, when `opens_operand`
/// accepts the two tokens after the run; otherwise step over nothing, leaving
/// the stream on the first `(`. An operand's parentheses are counted here and
/// closed by [`expect_close_parens`], so a long run of them costs no stack.
fn skip_open_parens(
    stream: &mut TokenStream,
    opens_operand: impl Fn([Option<&Token>; 2]) -> bool,
) -> usize {
    if !stream.takes_parenthesised_operands() {
        return 0;
    }
    let mut parens = 0;
    while matches!(stream.peek_at(parens), Some(Token::LParen)) {
        parens += 1;
    }
    if parens == 0 || !opens_operand([stream.peek_at(parens), stream.peek_at(parens + 1)]) {
        return 0;
    }
    for _ in 0..parens {
        stream.next();
    }
    parens
}

fn expect_close_parens(stream: &mut TokenStream, parens: usize) -> Result<(), String> {
    for _ in 0..parens {
        stream.expect(&Token::RParen)?;
    }
    Ok(())
}

/// Parse an operand: a path, a value ref or the size function, the last of
/// them also in parentheses, as in `(size(a)) = :n`, which DynamoDB runs
/// (captured in a Scan FilterExpression on DynamoDB in eu-west-2,
/// 2026-11-29). A path or a value in parentheses, `(a) = :v`, is the syntax
/// error it always was: nothing captured says DynamoDB reads it.
fn parse_operand(stream: &mut TokenStream) -> Result<Operand, String> {
    let parens = skip_open_parens(
        stream,
        |after| matches!(after, [Some(Token::Identifier(name)), Some(Token::LParen)] if name == "size"),
    );
    let operand = parse_bare_operand(stream)?;
    expect_close_parens(stream, parens)?;
    Ok(operand)
}

/// An operand with no parentheses around it.
fn parse_bare_operand(stream: &mut TokenStream) -> Result<Operand, String> {
    // size() is the one function that stands as an operand, its name read in
    // any case like every function's (see [`wrongly_cased_function`]). The
    // word with no argument list after it is a syntax error at the token that
    // follows: what DynamoDB says of `size = :n` was not captured.
    if let Some(Token::Identifier(name)) = stream.peek()
        && name.eq_ignore_ascii_case("size")
    {
        stream.next();
        stream.expect(&Token::LParen)?;
        let path = parse_path_argument(stream)?;
        expect_function_close(stream)?;
        return Ok(Operand::Size(path));
    }

    match stream.peek() {
        Some(Token::ValueRef(_)) => {
            if let Some(Token::ValueRef(name)) = stream.next().cloned() {
                Ok(Operand::ValueRef(name))
            } else {
                unreachable!()
            }
        }
        Some(Token::Identifier(_)) | Some(Token::NameRef(_)) => {
            let path = parse_raw_path(stream)?;
            Ok(Operand::Path(path))
        }
        Some(t) => Err(format!("Expected operand, got {t}")),
        None => Err("Expected operand, got end of expression".to_string()),
    }
}

/// Parse a raw document path (not resolving #names yet).
/// Path format: `ident(.ident | [n])*`
///
/// A token that doesn't fit is left unconsumed, so a caller building a
/// `token: ..., near: ...` error finds the stream on it.
pub fn parse_raw_path(stream: &mut TokenStream) -> Result<Vec<PathElement>, String> {
    parse_raw_path_with(stream, |number| {
        number
            .parse()
            .map_err(|_| format!("Invalid index: {number}"))
    })
}

/// [`parse_raw_path`] with the caller's reading of the number in a list index,
/// for an expression that holds an index to a range of its own.
pub fn parse_raw_path_with(
    stream: &mut TokenStream,
    index: impl Fn(&str) -> Result<usize, String>,
) -> Result<Vec<PathElement>, String> {
    let first = path_name(stream, "Expected attribute name")?;
    let mut path = vec![first];

    loop {
        match stream.peek() {
            Some(Token::Dot) => {
                stream.next();
                path.push(path_name(stream, "Expected attribute name after '.'")?);
            }
            Some(Token::LBracket) => {
                stream.next();
                let idx = match stream.peek() {
                    Some(Token::Number(n)) => index(n)?,
                    Some(t) => return Err(format!("Expected number in brackets, got {t}")),
                    None => return Err("Expected number in brackets".to_string()),
                };
                stream.next();
                path.push(PathElement::Index(idx));
                stream.expect(&Token::RBracket)?;
            }
            _ => break,
        }
    }

    Ok(path)
}

/// One name in a document path: an identifier that isn't a reserved word, or
/// a `#name`.
fn path_name(stream: &mut TokenStream, expected: &str) -> Result<PathElement, String> {
    let element = match stream.peek() {
        Some(Token::Identifier(name)) => {
            if !stream.reads_reserved_words_as_names() && super::reserved::is_reserved_keyword(name)
            {
                return Err(format!(
                    "Attribute name is a reserved keyword; reserved keyword: {name}"
                ));
            }
            PathElement::Attribute(name.clone())
        }
        Some(Token::NameRef(name)) => PathElement::Attribute(name.clone()),
        Some(t) => return Err(format!("{expected}, got {t}")),
        None => return Err(format!("{expected}, got end of expression")),
    };
    stream.next();
    Ok(element)
}

// ---------------------------------------------------------------------------
// Value resolution
// ---------------------------------------------------------------------------

/// Resolve an operand to an AttributeValue, tracking usage.
fn resolve_operand(
    operand: &Operand,
    item: &HashMap<String, AttributeValue>,
    tracker: &TrackedExpressionAttributes,
) -> Result<Option<AttributeValue>, String> {
    match operand {
        Operand::Path(path) => {
            let resolved = resolve_path_elements(path, tracker)?;
            Ok(resolve_path(item, &resolved))
        }
        Operand::ValueRef(name) => {
            let val = tracker.resolve_value(name)?;
            Ok(Some(val.clone()))
        }
        Operand::Size(path) => {
            let resolved = resolve_path_elements(path, tracker)?;
            match resolve_path(item, &resolved) {
                Some(val) => {
                    let size = match &val {
                        // DynamoDB measures string size in UTF-16 code units,
                        // not UTF-8 bytes (so a surrogate pair counts as 2).
                        AttributeValue::S(s) => s.encode_utf16().count(),
                        AttributeValue::B(b) => b.len(),
                        AttributeValue::SS(set) => set.len(),
                        AttributeValue::NS(set) => set.len(),
                        AttributeValue::BS(set) => set.len(),
                        AttributeValue::L(list) => list.len(),
                        AttributeValue::M(map) => map.len(),
                        // size() does not apply to N, BOOL or NULL, so there is nothing to return
                        // so the comparison evaluates to false (no match).
                        _ => return Ok(None),
                    };
                    Ok(Some(AttributeValue::N(size.to_string())))
                }
                None => Ok(None),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Comparison logic
// ---------------------------------------------------------------------------

/// Compare two AttributeValues using a comparison operator.
///
/// Shared with the PartiQL executor, which reaches the same predicates by a
/// different route, and with the SearchVectors filter evaluation, so its
/// wire-shape comparisons agree with the condition machinery (numeric `N`
/// comparison in particular). The two had separate implementations and drifted: PartiQL's
/// handled strings, numbers and booleans and answered every other type from a
/// catch-all. A capture against real DynamoDB found the two surfaces agree on
/// every type, so there is one set of semantics to implement and this is it.
pub(crate) fn compare_values(left: &AttributeValue, op: &CompOp, right: &AttributeValue) -> bool {
    match (left, right) {
        // String comparisons
        (AttributeValue::S(a), AttributeValue::S(b)) => compare_ord(a, b, op),

        // Number comparisons: f64 fast-path for common cases, BigDecimal for edge cases
        (AttributeValue::N(a), AttributeValue::N(b)) => {
            // Fast path: f64 is exact for ≤15 significant digits with no scientific notation
            if can_use_f64(a)
                && can_use_f64(b)
                && let (Ok(fa), Ok(fb)) = (a.parse::<f64>(), b.parse::<f64>())
                && fa.is_finite()
                && fb.is_finite()
            {
                return compare_ord(&fa, &fb, op);
            }
            // Slow path: BigDecimal for 38-digit precision edge cases
            use bigdecimal::BigDecimal;
            use std::str::FromStr;
            match (BigDecimal::from_str(a), BigDecimal::from_str(b)) {
                (Ok(da), Ok(db)) => compare_ord(&da, &db, op),
                _ => false,
            }
        }

        // Binary comparisons
        (AttributeValue::B(a), AttributeValue::B(b)) => compare_ord(a, b, op),

        // Bool: only equality
        (AttributeValue::BOOL(a), AttributeValue::BOOL(b)) => match op {
            CompOp::Eq => a == b,
            CompOp::Ne => a != b,
            _ => false,
        },

        // Null: only equality
        (AttributeValue::NULL(a), AttributeValue::NULL(b)) => match op {
            CompOp::Eq => a == b,
            CompOp::Ne => a != b,
            _ => false,
        },

        // String Set: set equality (order-independent)
        (AttributeValue::SS(a), AttributeValue::SS(b)) => {
            let mut sa = a.clone();
            let mut sb = b.clone();
            sa.sort();
            sb.sort();
            match op {
                CompOp::Eq => sa == sb,
                CompOp::Ne => sa != sb,
                _ => false,
            }
        }

        // Number Set: set equality (order-independent). Compared via the canonical
        // numeric form (full 38-digit precision), matching how NS duplicates are
        // detected on write. f64 would collapse values differing only beyond ~15
        // significant digits and wrongly report distinct sets as equal.
        (AttributeValue::NS(a), AttributeValue::NS(b)) => {
            if a.len() != b.len() {
                return matches!(op, CompOp::Ne);
            }
            let mut na: Vec<String> = a
                .iter()
                .map(|n| crate::types::normalize_dynamo_number(n))
                .collect();
            let mut nb: Vec<String> = b
                .iter()
                .map(|n| crate::types::normalize_dynamo_number(n))
                .collect();
            na.sort();
            nb.sort();
            match op {
                CompOp::Eq => na == nb,
                CompOp::Ne => na != nb,
                _ => false,
            }
        }

        // Binary Set: set equality (order-independent)
        (AttributeValue::BS(a), AttributeValue::BS(b)) => {
            let mut sa = a.clone();
            let mut sb = b.clone();
            sa.sort();
            sb.sort();
            match op {
                CompOp::Eq => sa == sb,
                CompOp::Ne => sa != sb,
                _ => false,
            }
        }

        // List: element-wise deep equality, order-sensitive. Recurses so nested
        // numbers and documents use the same comparison semantics as scalars.
        // DynamoDB only allows = and <> on documents, not ordering.
        (AttributeValue::L(a), AttributeValue::L(b)) => {
            let equal = a.len() == b.len()
                && a.iter()
                    .zip(b.iter())
                    .all(|(x, y)| compare_values(x, &CompOp::Eq, y));
            match op {
                CompOp::Eq => equal,
                CompOp::Ne => !equal,
                _ => false,
            }
        }

        // Map: key-set plus per-key deep equality, order-independent. Recurses so
        // nested numbers normalise (1 == 1.0) and nested documents compare deeply.
        (AttributeValue::M(a), AttributeValue::M(b)) => {
            let equal = a.len() == b.len()
                && a.iter().all(|(k, av)| {
                    b.get(k)
                        .is_some_and(|bv| compare_values(av, &CompOp::Eq, bv))
                });
            match op {
                CompOp::Eq => equal,
                CompOp::Ne => !equal,
                _ => false,
            }
        }

        // Different types: only <> is true
        _ => matches!(op, CompOp::Ne),
    }
}

fn compare_ord<T: PartialOrd>(a: &T, b: &T, op: &CompOp) -> bool {
    match op {
        CompOp::Eq => a == b,
        CompOp::Ne => a != b,
        CompOp::Lt => a < b,
        CompOp::Le => a <= b,
        CompOp::Gt => a > b,
        CompOp::Ge => a >= b,
    }
}

/// Walk a condition expression and track all attribute name and value references
/// without evaluating. Used for pre-validation to detect unused names/values.
pub fn track_references(
    expr: &ConditionExpr,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    try_each_term(expr, |term| match term {
        ConditionExpr::Comparison { left, op: _, right } => {
            track_operand_refs(left, tracker)?;
            track_operand_refs(right, tracker)
        }
        ConditionExpr::Between { operand, lo, hi } => {
            track_operand_refs(operand, tracker)?;
            track_operand_refs(lo, tracker)?;
            track_operand_refs(hi, tracker)
        }
        ConditionExpr::In { operand, values } => {
            track_operand_refs(operand, tracker)?;
            for v in values {
                track_operand_refs(v, tracker)?;
            }
            Ok(())
        }
        ConditionExpr::AttributeExists(path) | ConditionExpr::AttributeNotExists(path) => {
            track_cond_path_refs(path, tracker)
        }
        ConditionExpr::AttributeType(path, type_op) => {
            track_cond_path_refs(path, tracker)?;
            track_operand_refs(type_op, tracker)
        }
        ConditionExpr::BeginsWith(a, b) | ConditionExpr::Contains(a, b) => {
            track_operand_refs(a, tracker)?;
            track_operand_refs(b, tracker)
        }
        ConditionExpr::And(..) | ConditionExpr::Or(..) | ConditionExpr::Not(_) => Ok(()),
    })
}

fn track_operand_refs(
    operand: &Operand,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    match operand {
        Operand::Path(path) => track_cond_path_refs(path, tracker),
        Operand::ValueRef(name) => {
            tracker.resolve_value(name)?;
            Ok(())
        }
        Operand::Size(path) => track_cond_path_refs(path, tracker),
    }
}

fn track_cond_path_refs(
    path: &[PathElement],
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    for elem in path {
        if let PathElement::Attribute(name) = elem
            && name.starts_with('#')
        {
            tracker.resolve_name(name)?;
        }
    }
    Ok(())
}

/// The type names `attribute_type` accepts, matched as written.
const ATTRIBUTE_TYPE_NAMES: [&str; 10] =
    ["S", "SS", "N", "NS", "B", "BS", "BOOL", "NULL", "L", "M"];

/// Semantic validation that needs resolved names and/or values, run before
/// any item is read so that it refuses on an empty table the way DynamoDB
/// does. Returns the raw reason; callers add the `Invalid <X>Expression:`
/// prefix.
///
/// - `contains` given the same operand twice: the first operand must be
///   distinct from the rest.
/// - `begins_with` given a value that is not a string or binary.
///
/// These two are the rules Dynoxide has long applied. The ones added since
/// are in [`validate_operand_rules`], which runs later.
pub fn validate_operand_semantics(
    expr: &ConditionExpr,
    names: &Option<HashMap<String, String>>,
    values: &Option<HashMap<String, AttributeValue>>,
) -> Result<(), String> {
    try_each_term(expr, |term| match term {
        ConditionExpr::Contains(first, rest) if first == rest => {
            Err(not_distinct("contains", first, names))
        }
        ConditionExpr::BeginsWith(_, Operand::ValueRef(prefix)) => {
            match values.as_ref().and_then(|m| m.get(prefix.as_str())) {
                Some(value) if !matches!(value, AttributeValue::S(_) | AttributeValue::B(_)) => {
                    Err(incorrect_operand_type("begins_with", value))
                }
                _ => Ok(()),
            }
        }
        _ => Ok(()),
    })
}

/// The functions a condition or a key condition can call.
const FUNCTION_NAMES: [&str; 6] = [
    "attribute_exists",
    "attribute_not_exists",
    "attribute_type",
    "begins_with",
    "contains",
    "size",
];

/// The refusal of the first function call in `expr` whose name is one of the
/// functions but not written in lower case, as `Size(a)` and `SIZE(a)` are.
///
/// DynamoDB refuses `Size` and `SIZE` as unknown functions, naming them as
/// written (captured on the left of a comparison in a Scan FilterExpression,
/// eu-west-2, 2026-11-29). The other functions, the other operations and a
/// KeyConditionExpression are held to the same rule by inference.
///
/// The parsers read a function's name in any case, as they did before this
/// rule, so a request whose wrongly cased name sits beside another fault is
/// refused for that fault, as it was: nothing captured says which DynamoDB
/// reports. This is checked with [`validate_operand_rules`], ahead of the
/// rules there, and by a Query once its key condition has passed every other
/// check.
pub(crate) fn wrongly_cased_function(expr: &str) -> Option<String> {
    let tokens = tokenize(expr).ok()?;
    tokens.windows(2).find_map(|pair| match pair {
        [(Token::Identifier(name), _), (Token::LParen, _)]
            if !FUNCTION_NAMES.contains(&name.as_str())
                && FUNCTION_NAMES.contains(&name.to_ascii_lowercase().as_str()) =>
        {
            Some(format!("Invalid function name; function: {name}"))
        }
        _ => None,
    })
}

/// The operand rules added to the two in [`validate_operand_semantics`] and
/// the two on BETWEEN's bounds in [`validate_static`], after the case of
/// `text`'s function names (see [`wrongly_cased_function`]). `text` is the
/// expression `expr` was read from. Returns the raw reason; callers add the
/// `Invalid <X>Expression:` prefix.
///
/// - A comparison, `begins_with`, `contains` or `attribute_type` whose
///   operands are the same document path once its `#names` are resolved: the
///   first operand must be distinct from the rest.
/// - `<`, `<=`, `>`, `>=` or BETWEEN given a value with no order: a BOOL, a
///   NULL, a set, a list or a map. Dynoxide used to run these, failing a
///   write's condition and returning nothing from a read.
/// - `attribute_type` given a type name DynamoDB doesn't have.
///
/// What was captured on DynamoDB (eu-west-2, 2026-11-29), each as the only
/// fault in its request:
///
/// - the distinct-operand rule for `=` and `begins_with` on a DeleteItem
///   condition and for `<>`, `>`, `begins_with` and `attribute_type` on a Scan
///   filter, with a top-level attribute, a nested one (`[info, label]`) and
///   ones given through `#names`;
/// - the operand type: on PutItem, the four ordering comparisons with a BOOL,
///   a NULL, a set, a list and a map, and BETWEEN with two BOOL bounds; on a
///   Scan filter, the four with a BOOL, a NULL and a list, `<` and `>` with a
///   set, `>` with a map, and BETWEEN with set bounds; on a Query filter,
///   `<=` and `>=` with a BOOL and a NULL, and `<` with a set; and `>` with a
///   BOOL on UpdateItem, DeleteItem and each TransactWriteItems action;
/// - the type name on DeleteItem, a Query filter and a ConditionCheck.
///
/// Everything else here follows from those without a capture of its own: each
/// rule on the operations it wasn't captured on, the distinct-operand rule
/// for the other comparisons, for `contains` under two spellings of one path
/// and for a path that ends in a list index (rendered `[l, [0]]`), and
/// BETWEEN with a bound of any other unordered type.
///
/// Where a request has one of these faults and another fault besides,
/// nothing captured says which DynamoDB reports, so the other fault, which
/// Dynoxide already reported, still is. An operation makes this check once,
/// whether or not there is an item to evaluate the condition against, and
/// what it finds refuses only a request that would otherwise have run:
///
/// - PutItem, DeleteItem, Query and Scan make it where they are about to
///   evaluate the caller's condition or filter. Every other refusal they can
///   make has been made by then: a missing table, a key that doesn't fit the
///   schema, a bad starting key.
/// - UpdateItem reports it where the update would have failed its condition
///   or been written, since an update can be refused after its condition has
///   held (a SET on a key attribute, an operand of the wrong type).
/// - TransactWriteItems reports it once the actions have been run, unless one
///   of them cancels the transaction with a `ValidationError` reason.
///
/// For the same reason every older rule is checked across the whole
/// expression before any of these, and BETWEEN's bounds of two types are
/// reported as that, not as an unordered type.
pub fn validate_operand_rules(
    text: &str,
    expr: &ConditionExpr,
    names: &Option<HashMap<String, String>>,
    values: &Option<HashMap<String, AttributeValue>>,
) -> Result<(), String> {
    if let Some(fault) = wrongly_cased_function(text) {
        return Err(fault);
    }
    let value_of = |operand: &Operand| match operand {
        Operand::ValueRef(name) => values.as_ref().and_then(|m| m.get(name.as_str())),
        Operand::Path(_) | Operand::Size(_) => None,
    };
    try_each_term(expr, |term| match term {
        ConditionExpr::Comparison { left, op, right } => {
            if same_path(left, right, names) {
                return Err(not_distinct(op.symbol(), left, names));
            }
            if matches!(op, CompOp::Lt | CompOp::Le | CompOp::Gt | CompOp::Ge) {
                for operand in [left, right] {
                    if let Some(value) = value_of(operand)
                        && !has_an_order(value)
                    {
                        return Err(incorrect_operand_type(op.symbol(), value));
                    }
                }
            }
            Ok(())
        }
        ConditionExpr::Between { operand, lo, hi } => {
            for value in [operand, lo, hi].into_iter().filter_map(value_of) {
                if !has_an_order(value) {
                    return Err(incorrect_operand_type("BETWEEN", value));
                }
            }
            Ok(())
        }
        ConditionExpr::Contains(first, rest) => {
            if same_path(first, rest, names) {
                return Err(not_distinct("contains", first, names));
            }
            Ok(())
        }
        ConditionExpr::BeginsWith(first, prefix) => {
            if same_path(first, prefix, names) {
                return Err(not_distinct("begins_with", first, names));
            }
            Ok(())
        }
        ConditionExpr::AttributeType(path, type_operand) => {
            let first = Operand::Path(path.clone());
            if same_path(&first, type_operand, names) {
                return Err(not_distinct("attribute_type", &first, names));
            }
            if let Some(AttributeValue::S(name)) = value_of(type_operand)
                && !ATTRIBUTE_TYPE_NAMES.contains(&name.as_str())
            {
                return Err(format!(
                    "Invalid attribute type name found; type: {name}, valid types: {{{}}}",
                    ATTRIBUTE_TYPE_NAMES.join(",")
                ));
            }
            Ok(())
        }
        ConditionExpr::In { .. }
        | ConditionExpr::AttributeExists(_)
        | ConditionExpr::AttributeNotExists(_)
        | ConditionExpr::And(..)
        | ConditionExpr::Or(..)
        | ConditionExpr::Not(_) => Ok(()),
    })
}

/// Whether `<`, `<=`, `>`, `>=` and BETWEEN can take a value of this type.
fn has_an_order(value: &AttributeValue) -> bool {
    matches!(
        value,
        AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_)
    )
}

fn incorrect_operand_type(operator: &str, value: &AttributeValue) -> String {
    format!(
        "Incorrect operand type for operator or function; operator or function: {operator}, \
         operand type: {}",
        value.type_name()
    )
}

fn not_distinct(
    operator: &str,
    first: &Operand,
    names: &Option<HashMap<String, String>>,
) -> String {
    format!(
        "The first operand must be distinct from the remaining operands for this operator or \
         function; operator: {operator}, first operand: [{}]",
        render_operand_name(first, names)
    )
}

/// A path's elements with each `#name` replaced by the attribute it stands
/// for, so `#a.b` and `a.#b` are seen to be the same path.
fn resolved_path(
    path: &[PathElement],
    names: &Option<HashMap<String, String>>,
) -> Vec<PathElement> {
    path.iter()
        .map(|element| match element {
            PathElement::Attribute(name) if name.starts_with('#') => PathElement::Attribute(
                names
                    .as_ref()
                    .and_then(|m| m.get(name))
                    .cloned()
                    .unwrap_or_else(|| name.clone()),
            ),
            other => other.clone(),
        })
        .collect()
}

/// Whether two operands are the same document path once their names are
/// resolved. `size(a)` is a different operand from `a`.
fn same_path(a: &Operand, b: &Operand, names: &Option<HashMap<String, String>>) -> bool {
    match (a, b) {
        (Operand::Path(a), Operand::Path(b)) => resolved_path(a, names) == resolved_path(b, names),
        _ => false,
    }
}

/// Render an operand's path for error messages, resolving `#name` aliases:
/// the path's parts in order, as DynamoDB lists them (`info.label` is
/// `info, label`).
fn render_operand_name(op: &Operand, names: &Option<HashMap<String, String>>) -> String {
    let elems = match op {
        Operand::Path(elems) | Operand::Size(elems) => elems,
        Operand::ValueRef(name) => return name.clone(),
    };
    resolved_path(elems, names)
        .iter()
        .map(|e| match e {
            PathElement::Attribute(a) => a.clone(),
            PathElement::Index(i) => format!("[{i}]"),
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Statically validate a condition expression against ExpressionAttributeValues.
///
/// Checks BETWEEN bounds for:
/// - Same data type (lower and upper bound must have the same type)
/// - Correct ordering (lower bound must not be greater than upper bound)
///
/// PutItem, UpdateItem and DeleteItem make this check before the table is
/// looked up, as they did. Query and Scan, which didn't make it, make it
/// where the filter is about to be run, and a transaction once every other
/// check it makes before it starts has passed.
///
/// Returns the raw reason; callers add the `Invalid <X>Expression:` prefix, so
/// a FilterExpression on Query or Scan names itself rather than a
/// ConditionExpression. Captured for a filter on DynamoDB in eu-west-2,
/// 2026-11-29: bounds the wrong way round on a Scan and on a Query, and
/// bounds of two types on a Scan. Bounds of two types on a Query are
/// inferred.
///
/// A bound of a type with no order is [`validate_operand_rules`]'s to refuse.
pub fn validate_static(
    expr: &ConditionExpr,
    values: &Option<HashMap<String, AttributeValue>>,
) -> Result<(), String> {
    try_each_term(expr, |term| match term {
        ConditionExpr::Between { operand: _, lo, hi } => {
            let Some(vals) = values else {
                return Ok(());
            };
            let value_of = |operand: &Operand| match operand {
                Operand::ValueRef(name) => vals.get(name.as_str()),
                Operand::Path(_) | Operand::Size(_) => None,
            };
            // The bounds are compared only when both are values.
            if let (Some(lo_v), Some(hi_v)) = (value_of(lo), value_of(hi)) {
                // Check same data type
                if std::mem::discriminant(lo_v) != std::mem::discriminant(hi_v) {
                    return Err(format!(
                        "The BETWEEN operator requires same data type for lower and upper bounds; \
                         lower bound operand: AttributeValue: {{{}}}, upper bound operand: AttributeValue: {{{}}}",
                        format_av_for_error(lo_v),
                        format_av_for_error(hi_v),
                    ));
                }
                // Check ordering
                if compare_values(lo_v, &CompOp::Gt, hi_v) {
                    return Err(format!(
                        "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; \
                         lower bound operand: AttributeValue: {{{}}}, upper bound operand: AttributeValue: {{{}}}",
                        format_av_for_error(lo_v),
                        format_av_for_error(hi_v),
                    ));
                }
            }
            Ok(())
        }
        _ => Ok(()),
    })
}

/// Format an AttributeValue for error messages (e.g., "S:hello", "N:42").
fn format_av_for_error(av: &AttributeValue) -> String {
    match av {
        AttributeValue::S(s) => format!("S:{s}"),
        AttributeValue::N(n) => format!("N:{n}"),
        AttributeValue::B(b) => {
            use base64::Engine;
            format!("B:{}", base64::engine::general_purpose::STANDARD.encode(b))
        }
        AttributeValue::BOOL(b) => format!("BOOL:{b}"),
        AttributeValue::NULL(_) => "NULL:true".to_string(),
        AttributeValue::SS(set) => format!("SS:{set:?}"),
        AttributeValue::NS(set) => format!("NS:{set:?}"),
        AttributeValue::BS(_) => "BS:[...]".to_string(),
        AttributeValue::L(_) => "L:[...]".to_string(),
        AttributeValue::M(_) => "M:{...}".to_string(),
    }
}

/// Check for non-scalar key access in an expression.
///
/// DynamoDB rejects expressions that use `.` (map lookup) or `[]` (list index) on
/// key attributes. Returns the offending key attribute name if found.
///
/// `key_attrs` contains the effective key attribute names.
/// `index_key_attrs` contains secondary index key attribute names (for "IndexKey:" prefix).
pub fn check_non_scalar_key_access(
    expr: &ConditionExpr,
    attr_names: &Option<HashMap<String, String>>,
    key_attrs: &[String],
    index_key_attrs: &[String],
) -> Option<(String, bool)> {
    // Returns (attr_name, is_index_key)
    let mut result = None;
    check_non_scalar_key_access_inner(expr, attr_names, key_attrs, index_key_attrs, &mut result);
    result
}

fn check_non_scalar_key_access_inner(
    expr: &ConditionExpr,
    attr_names: &Option<HashMap<String, String>>,
    key_attrs: &[String],
    index_key_attrs: &[String],
    result: &mut Option<(String, bool)>,
) {
    if result.is_some() {
        return;
    }
    match expr {
        ConditionExpr::Comparison { left, right, .. } => {
            check_operand_non_scalar(left, attr_names, key_attrs, index_key_attrs, result);
            check_operand_non_scalar(right, attr_names, key_attrs, index_key_attrs, result);
        }
        ConditionExpr::Between { operand, lo, hi } => {
            check_operand_non_scalar(operand, attr_names, key_attrs, index_key_attrs, result);
            check_operand_non_scalar(lo, attr_names, key_attrs, index_key_attrs, result);
            check_operand_non_scalar(hi, attr_names, key_attrs, index_key_attrs, result);
        }
        ConditionExpr::In { operand, values } => {
            check_operand_non_scalar(operand, attr_names, key_attrs, index_key_attrs, result);
            for v in values {
                check_operand_non_scalar(v, attr_names, key_attrs, index_key_attrs, result);
            }
        }
        ConditionExpr::AttributeExists(path) | ConditionExpr::AttributeNotExists(path) => {
            check_path_non_scalar(path, attr_names, key_attrs, index_key_attrs, result);
        }
        ConditionExpr::AttributeType(path, _) => {
            check_path_non_scalar(path, attr_names, key_attrs, index_key_attrs, result);
        }
        ConditionExpr::BeginsWith(a, b) | ConditionExpr::Contains(a, b) => {
            check_operand_non_scalar(a, attr_names, key_attrs, index_key_attrs, result);
            check_operand_non_scalar(b, attr_names, key_attrs, index_key_attrs, result);
        }
        ConditionExpr::And(a, b) | ConditionExpr::Or(a, b) => {
            check_non_scalar_key_access_inner(a, attr_names, key_attrs, index_key_attrs, result);
            check_non_scalar_key_access_inner(b, attr_names, key_attrs, index_key_attrs, result);
        }
        ConditionExpr::Not(inner) => {
            check_non_scalar_key_access_inner(
                inner,
                attr_names,
                key_attrs,
                index_key_attrs,
                result,
            );
        }
    }
}

fn check_operand_non_scalar(
    operand: &Operand,
    attr_names: &Option<HashMap<String, String>>,
    key_attrs: &[String],
    index_key_attrs: &[String],
    result: &mut Option<(String, bool)>,
) {
    if result.is_some() {
        return;
    }
    match operand {
        Operand::Path(path) | Operand::Size(path) => {
            check_path_non_scalar(path, attr_names, key_attrs, index_key_attrs, result);
        }
        Operand::ValueRef(_) => {}
    }
}

fn check_path_non_scalar(
    path: &[PathElement],
    attr_names: &Option<HashMap<String, String>>,
    key_attrs: &[String],
    index_key_attrs: &[String],
    result: &mut Option<(String, bool)>,
) {
    if result.is_some() || path.len() <= 1 {
        return; // single-element paths are fine (scalar access)
    }
    if let Some(name) = resolve_top_level_path(path, attr_names) {
        if key_attrs.contains(&name) {
            *result = Some((name, false));
        } else if index_key_attrs.contains(&name) {
            *result = Some((name, true));
        }
    }
}

/// Extract the `:name` value references in a condition expression, sorted and
/// deduplicated, so a caller can check them against the values it holds.
/// The import rules are the only caller outside tests.
#[cfg(any(feature = "import", test))]
pub fn extract_value_refs(expr: &ConditionExpr) -> Vec<String> {
    let mut refs = Vec::new();
    collect_value_refs(expr, &mut refs);
    refs.sort();
    refs.dedup();
    refs
}

#[cfg(any(feature = "import", test))]
fn collect_value_refs(expr: &ConditionExpr, out: &mut Vec<String>) {
    match expr {
        ConditionExpr::Comparison { left, right, .. } => {
            collect_operand_value_ref(left, out);
            collect_operand_value_ref(right, out);
        }
        ConditionExpr::Between { operand, lo, hi } => {
            collect_operand_value_ref(operand, out);
            collect_operand_value_ref(lo, out);
            collect_operand_value_ref(hi, out);
        }
        ConditionExpr::In { operand, values } => {
            collect_operand_value_ref(operand, out);
            for v in values {
                collect_operand_value_ref(v, out);
            }
        }
        ConditionExpr::AttributeExists(_) | ConditionExpr::AttributeNotExists(_) => {}
        ConditionExpr::AttributeType(_, operand) => collect_operand_value_ref(operand, out),
        ConditionExpr::BeginsWith(a, b) | ConditionExpr::Contains(a, b) => {
            collect_operand_value_ref(a, out);
            collect_operand_value_ref(b, out);
        }
        ConditionExpr::And(a, b) | ConditionExpr::Or(a, b) => {
            collect_value_refs(a, out);
            collect_value_refs(b, out);
        }
        ConditionExpr::Not(inner) => collect_value_refs(inner, out),
    }
}

#[cfg(any(feature = "import", test))]
fn collect_operand_value_ref(operand: &Operand, out: &mut Vec<String>) {
    if let Operand::ValueRef(name) = operand {
        out.push(name.clone());
    }
}

/// Extract the top-level attribute names referenced in a condition expression.
///
/// Resolves `#name` references using `expression_attribute_names`.
/// For paths like `a.b.c` or `a[1]`, only the root attribute `a` is returned.
/// This is used for checking that FilterExpression doesn't reference key attributes.
pub fn extract_top_level_attributes(
    expr: &ConditionExpr,
    attr_names: &Option<HashMap<String, String>>,
) -> Vec<String> {
    let mut attrs = Vec::new();
    collect_top_level_attrs(expr, attr_names, &mut attrs);
    attrs.sort();
    attrs.dedup();
    attrs
}

fn collect_top_level_attrs(
    expr: &ConditionExpr,
    attr_names: &Option<HashMap<String, String>>,
    out: &mut Vec<String>,
) {
    match expr {
        ConditionExpr::Comparison { left, right, .. } => {
            collect_operand_top_attr(left, attr_names, out);
            collect_operand_top_attr(right, attr_names, out);
        }
        ConditionExpr::Between { operand, lo, hi } => {
            collect_operand_top_attr(operand, attr_names, out);
            collect_operand_top_attr(lo, attr_names, out);
            collect_operand_top_attr(hi, attr_names, out);
        }
        ConditionExpr::In { operand, values } => {
            collect_operand_top_attr(operand, attr_names, out);
            for v in values {
                collect_operand_top_attr(v, attr_names, out);
            }
        }
        ConditionExpr::AttributeExists(path) | ConditionExpr::AttributeNotExists(path) => {
            if let Some(name) = resolve_top_level_path(path, attr_names) {
                out.push(name);
            }
        }
        ConditionExpr::AttributeType(path, _) => {
            if let Some(name) = resolve_top_level_path(path, attr_names) {
                out.push(name);
            }
        }
        ConditionExpr::BeginsWith(a, b) | ConditionExpr::Contains(a, b) => {
            collect_operand_top_attr(a, attr_names, out);
            collect_operand_top_attr(b, attr_names, out);
        }
        ConditionExpr::And(a, b) | ConditionExpr::Or(a, b) => {
            collect_top_level_attrs(a, attr_names, out);
            collect_top_level_attrs(b, attr_names, out);
        }
        ConditionExpr::Not(inner) => {
            collect_top_level_attrs(inner, attr_names, out);
        }
    }
}

fn collect_operand_top_attr(
    operand: &Operand,
    attr_names: &Option<HashMap<String, String>>,
    out: &mut Vec<String>,
) {
    match operand {
        Operand::Path(path) => {
            if let Some(name) = resolve_top_level_path(path, attr_names) {
                out.push(name);
            }
        }
        Operand::Size(path) => {
            if let Some(name) = resolve_top_level_path(path, attr_names) {
                out.push(name);
            }
        }
        Operand::ValueRef(_) => {}
    }
}

fn resolve_top_level_path(
    path: &[PathElement],
    attr_names: &Option<HashMap<String, String>>,
) -> Option<String> {
    match path.first() {
        Some(PathElement::Attribute(name)) => {
            if name.starts_with('#') {
                attr_names
                    .as_ref()
                    .and_then(|m| m.get(name.as_str()))
                    .cloned()
            } else {
                Some(name.clone())
            }
        }
        _ => None,
    }
}

/// Extract the `#alias` name references in a condition expression, sorted
/// and deduplicated. The import rules are the only caller outside tests.
#[cfg(any(feature = "import", test))]
pub fn extract_name_refs(expr: &ConditionExpr) -> Vec<String> {
    let mut refs = Vec::new();
    collect_undefined_name_refs(expr, &None, &mut refs);
    refs.sort();
    refs.dedup();
    refs
}

/// Validate that all `#name` references in a condition expression are defined
/// in the provided `ExpressionAttributeNames` map. Returns `Err` with the
/// DynamoDB-style error message for the first undefined reference found.
pub fn validate_name_refs(
    expr: &ConditionExpr,
    attr_names: &Option<HashMap<String, String>>,
) -> Result<(), String> {
    let mut undefined = Vec::new();
    collect_undefined_name_refs(expr, attr_names, &mut undefined);
    if let Some(name) = undefined.first() {
        Err(format!(
            "An expression attribute name used in the document path is not defined; attribute name: {}",
            name
        ))
    } else {
        Ok(())
    }
}

fn collect_undefined_name_refs(
    expr: &ConditionExpr,
    attr_names: &Option<HashMap<String, String>>,
    out: &mut Vec<String>,
) {
    match expr {
        ConditionExpr::Comparison { left, right, .. } => {
            collect_operand_undefined_refs(left, attr_names, out);
            collect_operand_undefined_refs(right, attr_names, out);
        }
        ConditionExpr::Between { operand, lo, hi } => {
            collect_operand_undefined_refs(operand, attr_names, out);
            collect_operand_undefined_refs(lo, attr_names, out);
            collect_operand_undefined_refs(hi, attr_names, out);
        }
        ConditionExpr::In { operand, values } => {
            collect_operand_undefined_refs(operand, attr_names, out);
            for v in values {
                collect_operand_undefined_refs(v, attr_names, out);
            }
        }
        ConditionExpr::AttributeExists(path) | ConditionExpr::AttributeNotExists(path) => {
            collect_path_undefined_refs(path, attr_names, out);
        }
        ConditionExpr::AttributeType(path, operand) => {
            collect_path_undefined_refs(path, attr_names, out);
            collect_operand_undefined_refs(operand, attr_names, out);
        }
        ConditionExpr::BeginsWith(a, b) | ConditionExpr::Contains(a, b) => {
            collect_operand_undefined_refs(a, attr_names, out);
            collect_operand_undefined_refs(b, attr_names, out);
        }
        ConditionExpr::And(a, b) | ConditionExpr::Or(a, b) => {
            collect_undefined_name_refs(a, attr_names, out);
            collect_undefined_name_refs(b, attr_names, out);
        }
        ConditionExpr::Not(inner) => {
            collect_undefined_name_refs(inner, attr_names, out);
        }
    }
}

fn collect_operand_undefined_refs(
    operand: &Operand,
    attr_names: &Option<HashMap<String, String>>,
    out: &mut Vec<String>,
) {
    match operand {
        Operand::Path(path) | Operand::Size(path) => {
            collect_path_undefined_refs(path, attr_names, out);
        }
        Operand::ValueRef(_) => {}
    }
}

fn collect_path_undefined_refs(
    path: &[PathElement],
    attr_names: &Option<HashMap<String, String>>,
    out: &mut Vec<String>,
) {
    for elem in path {
        if let PathElement::Attribute(name) = elem
            && name.starts_with('#')
        {
            let defined = attr_names
                .as_ref()
                .is_some_and(|m| m.contains_key(name.as_str()));
            if !defined && !out.contains(name) {
                out.push(name.clone());
            }
        }
    }
}

/// Returns true if a DynamoDB number string can be safely compared using f64.
/// f64 has 15-17 significant decimal digits of precision; ≤15 digit strings
/// are always exactly representable so no precision is lost.
fn can_use_f64(s: &str) -> bool {
    // Reject scientific notation: uncommon and complicates digit counting
    if s.contains('E') || s.contains('e') {
        return false;
    }
    // Count digit characters (skip sign and decimal point).
    // If total digits ≤ 15, the number fits exactly in f64.
    let digit_count = s.bytes().filter(|b| b.is_ascii_digit()).count();
    digit_count <= 15
}

#[cfg(test)]
mod name_ref_tests {
    use super::*;

    #[test]
    fn extract_name_refs_walks_every_expression_shape() {
        // The twin of extract_value_refs, added for the same purpose and
        // never tested. A shape it forgets to walk means an alias used only
        // there reads as unused, and the rule is rejected for a reason that
        // is not true.
        let cases = [
            ("attribute_exists(#a)", vec!["#a"]),
            ("#a = :v", vec!["#a"]),
            ("NOT attribute_exists(#a)", vec!["#a"]),
            ("#a = :v AND #b = :w", vec!["#a", "#b"]),
            ("#a = :v OR (#b = :w AND #c = :x)", vec!["#a", "#b", "#c"]),
            ("begins_with(#a, :v)", vec!["#a"]),
            ("contains(#a, :v)", vec!["#a"]),
            ("attribute_type(#a, :v)", vec!["#a"]),
            ("size(#a) > :v", vec!["#a"]),
            ("#a BETWEEN :v AND :w", vec!["#a"]),
            ("#a IN (:v, :w)", vec!["#a"]),
        ];
        for (expr, want) in cases {
            let parsed = parse(expr).unwrap_or_else(|e| panic!("{expr}: {e}"));
            let got = extract_name_refs(&parsed);
            let want: Vec<String> = want.into_iter().map(str::to_string).collect();
            assert_eq!(got, want, "{expr}");
        }
    }

    #[test]
    fn an_expression_with_no_aliases_yields_none() {
        let parsed = parse("attribute_exists(email)").unwrap();
        assert!(extract_name_refs(&parsed).is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expressions::evaluate_without_tracking;

    fn make_item(pairs: &[(&str, AttributeValue)]) -> HashMap<String, AttributeValue> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn vals(pairs: &[(&str, AttributeValue)]) -> Option<HashMap<String, AttributeValue>> {
        Some(make_item(pairs))
    }

    fn names(pairs: &[(&str, &str)]) -> Option<HashMap<String, String>> {
        Some(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    #[test]
    fn test_simple_equality() {
        let expr = parse("pk = :val").unwrap();
        let item = make_item(&[("pk", AttributeValue::S("hello".into()))]);
        let av = vals(&[(":val", AttributeValue::S("hello".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_inequality() {
        let expr = parse("pk <> :val").unwrap();
        let item = make_item(&[("pk", AttributeValue::S("hello".into()))]);
        let av = vals(&[(":val", AttributeValue::S("world".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_numeric_comparison() {
        let expr = parse("price > :min").unwrap();
        let item = make_item(&[("price", AttributeValue::N("42".into()))]);
        let av = vals(&[(":min", AttributeValue::N("10".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_between() {
        let expr = parse("age BETWEEN :lo AND :hi").unwrap();
        let item = make_item(&[("age", AttributeValue::N("25".into()))]);
        let av = vals(&[
            (":lo", AttributeValue::N("18".into())),
            (":hi", AttributeValue::N("65".into())),
        ]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_in_operator() {
        let expr = parse("state_val IN (:s1, :s2, :s3)").unwrap();
        let item = make_item(&[("state_val", AttributeValue::S("active".into()))]);
        let av = vals(&[
            (":s1", AttributeValue::S("active".into())),
            (":s2", AttributeValue::S("pending".into())),
            (":s3", AttributeValue::S("closed".into())),
        ]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_attribute_exists() {
        let expr = parse("attribute_exists(email)").unwrap();
        let item = make_item(&[("email", AttributeValue::S("a@b.com".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &None).unwrap());

        let empty_item: HashMap<String, AttributeValue> = HashMap::new();
        assert!(!evaluate_without_tracking(&expr, &empty_item, &None, &None).unwrap());
    }

    #[test]
    fn test_attribute_not_exists() {
        let expr = parse("attribute_not_exists(email)").unwrap();
        let item: HashMap<String, AttributeValue> = HashMap::new();
        assert!(evaluate_without_tracking(&expr, &item, &None, &None).unwrap());
    }

    #[test]
    fn test_extract_value_refs_walks_every_operand_slot() {
        let expr = parse(
            "begins_with(pk, :p) AND (age BETWEEN :lo AND :hi OR NOT tier IN (:a, :p)) \
             AND attribute_type(x, :t) AND contains(tags, :tag) AND size(n) > :n",
        )
        .unwrap();
        assert_eq!(
            extract_value_refs(&expr),
            vec![":a", ":hi", ":lo", ":n", ":p", ":t", ":tag"]
        );
        assert!(extract_value_refs(&parse("attribute_exists(pk)").unwrap()).is_empty());
    }

    #[test]
    fn test_begins_with() {
        let expr = parse("begins_with(sk, :prefix)").unwrap();
        let item = make_item(&[("sk", AttributeValue::S("user#123".into()))]);
        let av = vals(&[(":prefix", AttributeValue::S("user#".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_contains_string() {
        let expr = parse("contains(description, :sub)").unwrap();
        let item = make_item(&[("description", AttributeValue::S("hello world".into()))]);
        let av = vals(&[(":sub", AttributeValue::S("world".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_contains_string_set() {
        let expr = parse("contains(tags, :tag)").unwrap();
        let item = make_item(&[(
            "tags",
            AttributeValue::SS(vec!["rust".into(), "dynamo".into()]),
        )]);
        let av = vals(&[(":tag", AttributeValue::S("rust".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn contains_matches_a_number_set_by_value_not_spelling() {
        // A rules file is written by hand, so it supplies whichever spelling
        // the author typed. Comparing the text meant a set holding `1.0` did
        // not contain `1`, the rule did not fire, and the value it was there
        // to remove stayed in the output.
        let expr = parse("contains(scores, :n)").unwrap();
        let item = make_item(&[("scores", AttributeValue::NS(vec!["1.0".into(), "2".into()]))]);
        for spelling in ["1", "1.0", "1.00", "0.1e1"] {
            let av = vals(&[(":n", AttributeValue::N(spelling.into()))]);
            assert!(
                evaluate_without_tracking(&expr, &item, &None, &av).unwrap(),
                "the set holds this number, spelled {spelling:?}"
            );
        }
    }

    #[test]
    fn contains_still_says_no_to_a_number_the_set_does_not_hold() {
        // The other direction, so the comparison above is not simply true.
        let expr = parse("contains(scores, :n)").unwrap();
        let item = make_item(&[("scores", AttributeValue::NS(vec!["1.0".into(), "2".into()]))]);
        let av = vals(&[(":n", AttributeValue::N("3".into()))]);
        assert!(!evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_size_function() {
        let expr = parse("size(label) > :len").unwrap();
        let item = make_item(&[("label", AttributeValue::S("Alice".into()))]);
        let av = vals(&[(":len", AttributeValue::N("3".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_and_operator() {
        let expr = parse("price > :min AND price < :max").unwrap();
        let item = make_item(&[("price", AttributeValue::N("50".into()))]);
        let av = vals(&[
            (":min", AttributeValue::N("10".into())),
            (":max", AttributeValue::N("100".into())),
        ]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_or_operator() {
        let expr = parse("state_val = :s1 OR state_val = :s2").unwrap();
        let item = make_item(&[("state_val", AttributeValue::S("pending".into()))]);
        let av = vals(&[
            (":s1", AttributeValue::S("active".into())),
            (":s2", AttributeValue::S("pending".into())),
        ]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_not_operator() {
        let expr = parse("NOT state_val = :val").unwrap();
        let item = make_item(&[("state_val", AttributeValue::S("active".into()))]);
        let av = vals(&[(":val", AttributeValue::S("closed".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_expression_attribute_names() {
        let expr = parse("#s = :val").unwrap();
        let item = make_item(&[("status", AttributeValue::S("active".into()))]);
        let an = names(&[("#s", "status")]);
        let av = vals(&[(":val", AttributeValue::S("active".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &an, &av).unwrap());
    }

    #[test]
    fn test_nested_path() {
        let expr = parse("profile.label = :val").unwrap();
        let mut nested = HashMap::new();
        nested.insert("label".to_string(), AttributeValue::S("Alice".into()));
        let item = make_item(&[("profile", AttributeValue::M(nested))]);
        let av = vals(&[(":val", AttributeValue::S("Alice".into()))]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_parenthesized() {
        let expr = parse("(a = :x OR b = :y) AND c = :z").unwrap();
        let item = make_item(&[
            ("a", AttributeValue::S("1".into())),
            ("b", AttributeValue::S("2".into())),
            ("c", AttributeValue::S("3".into())),
        ]);
        let av = vals(&[
            (":x", AttributeValue::S("wrong".into())),
            (":y", AttributeValue::S("2".into())),
            (":z", AttributeValue::S("3".into())),
        ]);
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_missing_attribute_is_false() {
        let expr = parse("nonexistent = :val").unwrap();
        let item: HashMap<String, AttributeValue> = HashMap::new();
        let av = vals(&[(":val", AttributeValue::S("x".into()))]);
        assert!(!evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_missing_attribute_ne_is_true() {
        let item: HashMap<String, AttributeValue> = HashMap::new();
        let av = vals(&[(":val", AttributeValue::S("working".into()))]);
        let expr = parse("nonexistent <> :val").unwrap();
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_missing_attribute_comparisons() {
        let item: HashMap<String, AttributeValue> = HashMap::new();
        let av = vals(&[(":val", AttributeValue::S("x".into()))]);
        for (op, expected) in [
            ("=", false),
            ("<>", true),
            ("<", false),
            ("<=", false),
            (">", false),
            (">=", false),
        ] {
            let expr = parse(&format!("nonexistent {} :val", op)).unwrap();
            assert_eq!(
                evaluate_without_tracking(&expr, &item, &None, &av).unwrap(),
                expected,
                "operator {} on missing attribute should be {}",
                op,
                expected
            );
        }
    }

    fn map_of(pairs: &[(&str, AttributeValue)]) -> AttributeValue {
        AttributeValue::M(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }

    // #103: equality on Map (M) attributes always returned false because
    // compare_values lacked an arm for M, falling through to the catch-all.
    #[test]
    fn test_map_equality_true() {
        let expr = parse("#s = :p").unwrap();
        let item = make_item(&[(
            "Status",
            map_of(&[("Union_Case", AttributeValue::S("Passive".into()))]),
        )]);
        let an = names(&[("#s", "Status")]);
        let av = vals(&[(
            ":p",
            map_of(&[("Union_Case", AttributeValue::S("Passive".into()))]),
        )]);
        assert!(evaluate_without_tracking(&expr, &item, &an, &av).unwrap());
    }

    #[test]
    fn test_map_equality_false_and_ne_true() {
        let item = make_item(&[(
            "Status",
            map_of(&[("Union_Case", AttributeValue::S("Passive".into()))]),
        )]);
        let an = names(&[("#s", "Status")]);
        let av = vals(&[(
            ":p",
            map_of(&[("Union_Case", AttributeValue::S("Active".into()))]),
        )]);

        let eq = parse("#s = :p").unwrap();
        assert!(!evaluate_without_tracking(&eq, &item, &an, &av).unwrap());

        let ne = parse("#s <> :p").unwrap();
        assert!(evaluate_without_tracking(&ne, &item, &an, &av).unwrap());
    }

    #[test]
    fn test_map_equality_is_key_order_independent() {
        let item = make_item(&[(
            "m",
            map_of(&[
                ("a", AttributeValue::S("1".into())),
                ("b", AttributeValue::S("2".into())),
            ]),
        )]);
        // Same entries, constructed in the opposite order.
        let av = vals(&[(
            ":p",
            map_of(&[
                ("b", AttributeValue::S("2".into())),
                ("a", AttributeValue::S("1".into())),
            ]),
        )]);
        let expr = parse("m = :p").unwrap();
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_map_equality_differing_key_sets() {
        // Same size, different keys: must not be equal.
        let item = make_item(&[("m", map_of(&[("a", AttributeValue::N("1".into()))]))]);
        let av = vals(&[(":p", map_of(&[("b", AttributeValue::N("1".into()))]))]);
        let expr = parse("m = :p").unwrap();
        assert!(!evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_nested_map_equality() {
        let item = make_item(&[(
            "m",
            map_of(&[("inner", map_of(&[("x", AttributeValue::S("v".into()))]))]),
        )]);
        let av = vals(&[(
            ":p",
            map_of(&[("inner", map_of(&[("x", AttributeValue::S("v".into()))]))]),
        )]);
        let expr = parse("m = :p").unwrap();
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_map_equality_normalises_nested_numbers() {
        // Nested numbers compare numerically: 1 == 1.0, consistent with scalar N.
        let item = make_item(&[("m", map_of(&[("n", AttributeValue::N("1".into()))]))]);
        let av = vals(&[(":p", map_of(&[("n", AttributeValue::N("1.0".into()))]))]);
        let expr = parse("m = :p").unwrap();
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_list_equality_true() {
        let item = make_item(&[(
            "l",
            AttributeValue::L(vec![
                AttributeValue::S("a".into()),
                AttributeValue::N("1".into()),
            ]),
        )]);
        let av = vals(&[(
            ":p",
            AttributeValue::L(vec![
                AttributeValue::S("a".into()),
                AttributeValue::N("1".into()),
            ]),
        )]);
        let expr = parse("l = :p").unwrap();
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_list_equality_is_order_sensitive() {
        let item = make_item(&[(
            "l",
            AttributeValue::L(vec![
                AttributeValue::S("a".into()),
                AttributeValue::S("b".into()),
            ]),
        )]);
        let av = vals(&[(
            ":p",
            AttributeValue::L(vec![
                AttributeValue::S("b".into()),
                AttributeValue::S("a".into()),
            ]),
        )]);
        let eq = parse("l = :p").unwrap();
        assert!(!evaluate_without_tracking(&eq, &item, &None, &av).unwrap());
        let ne = parse("l <> :p").unwrap();
        assert!(evaluate_without_tracking(&ne, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_map_ordering_operators_are_false() {
        let item = make_item(&[("m", map_of(&[("a", AttributeValue::S("1".into()))]))]);
        let av = vals(&[(":p", map_of(&[("a", AttributeValue::S("1".into()))]))]);
        for op in ["<", "<=", ">", ">="] {
            let expr = parse(&format!("m {} :p", op)).unwrap();
            assert!(
                !evaluate_without_tracking(&expr, &item, &None, &av).unwrap(),
                "ordering operator {} on maps should be false",
                op
            );
        }
    }

    #[test]
    fn test_list_ordering_operators_are_false() {
        let item = make_item(&[("l", AttributeValue::L(vec![AttributeValue::S("a".into())]))]);
        let av = vals(&[(":p", AttributeValue::L(vec![AttributeValue::S("a".into())]))]);
        for op in ["<", "<=", ">", ">="] {
            let expr = parse(&format!("l {} :p", op)).unwrap();
            assert!(
                !evaluate_without_tracking(&expr, &item, &None, &av).unwrap(),
                "ordering operator {} on lists should be false",
                op
            );
        }
    }

    // Ne on EQUAL documents must be false. The order-sensitivity tests only cover
    // Ne on unequal operands, so a constant-true Ne branch would otherwise survive.
    #[test]
    fn test_ne_on_equal_map_and_list_is_false() {
        let map_item = make_item(&[("m", map_of(&[("a", AttributeValue::S("1".into()))]))]);
        let map_av = vals(&[(":p", map_of(&[("a", AttributeValue::S("1".into()))]))]);
        let map_ne = parse("m <> :p").unwrap();
        assert!(!evaluate_without_tracking(&map_ne, &map_item, &None, &map_av).unwrap());

        let list_item = make_item(&[("l", AttributeValue::L(vec![AttributeValue::S("a".into())]))]);
        let list_av = vals(&[(":p", AttributeValue::L(vec![AttributeValue::S("a".into())]))]);
        let list_ne = parse("l <> :p").unwrap();
        assert!(!evaluate_without_tracking(&list_ne, &list_item, &None, &list_av).unwrap());
    }

    // <> on maps with differing key sets (same length) must be true.
    #[test]
    fn test_ne_on_differing_key_sets_is_true() {
        let item = make_item(&[("m", map_of(&[("a", AttributeValue::N("1".into()))]))]);
        let av = vals(&[(":p", map_of(&[("b", AttributeValue::N("1".into()))]))]);
        let expr = parse("m <> :p").unwrap();
        assert!(evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_empty_map_equality() {
        let item = make_item(&[("m", AttributeValue::M(HashMap::new()))]);
        let av = vals(&[(":p", AttributeValue::M(HashMap::new()))]);
        let eq = parse("m = :p").unwrap();
        assert!(evaluate_without_tracking(&eq, &item, &None, &av).unwrap());
        let ne = parse("m <> :p").unwrap();
        assert!(!evaluate_without_tracking(&ne, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_empty_list_equality() {
        let item = make_item(&[("l", AttributeValue::L(vec![]))]);
        let av = vals(&[(":p", AttributeValue::L(vec![]))]);
        let eq = parse("l = :p").unwrap();
        assert!(evaluate_without_tracking(&eq, &item, &None, &av).unwrap());
        let ne = parse("l <> :p").unwrap();
        assert!(!evaluate_without_tracking(&ne, &item, &None, &av).unwrap());
    }

    // A shared key whose values differ in type (S vs N) routes through the
    // cross-type catch-all on the recursive call and must compare not-equal.
    #[test]
    fn test_map_equality_type_mismatch_at_shared_key() {
        let item = make_item(&[("m", map_of(&[("x", AttributeValue::S("1".into()))]))]);
        let av = vals(&[(":p", map_of(&[("x", AttributeValue::N("1".into()))]))]);
        let eq = parse("m = :p").unwrap();
        assert!(!evaluate_without_tracking(&eq, &item, &None, &av).unwrap());
        let ne = parse("m <> :p").unwrap();
        assert!(evaluate_without_tracking(&ne, &item, &None, &av).unwrap());
    }

    #[test]
    fn test_list_length_mismatch_is_not_equal() {
        let item = make_item(&[("l", AttributeValue::L(vec![AttributeValue::S("a".into())]))]);
        let av = vals(&[(
            ":p",
            AttributeValue::L(vec![
                AttributeValue::S("a".into()),
                AttributeValue::S("b".into()),
            ]),
        )]);
        let expr = parse("l = :p").unwrap();
        assert!(!evaluate_without_tracking(&expr, &item, &None, &av).unwrap());
    }

    // IN routes through compare_values, so document operands now match correctly.
    #[test]
    fn test_in_operator_with_map_operands() {
        let item = make_item(&[(
            "m",
            map_of(&[("status", AttributeValue::S("active".into()))]),
        )]);
        let av = vals(&[
            (
                ":p1",
                map_of(&[("status", AttributeValue::S("closed".into()))]),
            ),
            (
                ":p2",
                map_of(&[("status", AttributeValue::S("active".into()))]),
            ),
        ]);
        let hit = parse("m IN (:p1, :p2)").unwrap();
        assert!(evaluate_without_tracking(&hit, &item, &None, &av).unwrap());

        let miss_av = vals(&[
            (
                ":p1",
                map_of(&[("status", AttributeValue::S("closed".into()))]),
            ),
            (
                ":p2",
                map_of(&[("status", AttributeValue::S("pending".into()))]),
            ),
        ]);
        let miss = parse("m IN (:p1, :p2)").unwrap();
        assert!(!evaluate_without_tracking(&miss, &item, &None, &miss_av).unwrap());
    }

    // contains(list, :v) compares each element via compare_values, so a map
    // element now matches deeply.
    #[test]
    fn test_contains_list_of_maps() {
        let item = make_item(&[(
            "l",
            AttributeValue::L(vec![
                map_of(&[("role", AttributeValue::S("admin".into()))]),
                map_of(&[("role", AttributeValue::S("viewer".into()))]),
            ]),
        )]);
        let hit_av = vals(&[(":p", map_of(&[("role", AttributeValue::S("admin".into()))]))]);
        let hit = parse("contains(l, :p)").unwrap();
        assert!(evaluate_without_tracking(&hit, &item, &None, &hit_av).unwrap());

        let miss_av = vals(&[(
            ":p",
            map_of(&[("role", AttributeValue::S("unknown".into()))]),
        )]);
        let miss = parse("contains(l, :p)").unwrap();
        assert!(!evaluate_without_tracking(&miss, &item, &None, &miss_av).unwrap());
    }

    // Number sets are compared at full precision: two 18-digit values differing only
    // in the last digit are distinct, where an f64 comparison would wrongly match them.
    #[test]
    fn test_number_set_equality_full_precision() {
        let item = make_item(&[("ns", AttributeValue::NS(vec!["100000000000000001".into()]))]);

        let same = vals(&[(":p", AttributeValue::NS(vec!["100000000000000001".into()]))]);
        let eq = parse("ns = :p").unwrap();
        assert!(evaluate_without_tracking(&eq, &item, &None, &same).unwrap());

        let off_by_one = vals(&[(":p", AttributeValue::NS(vec!["100000000000000002".into()]))]);
        let eq2 = parse("ns = :p").unwrap();
        assert!(!evaluate_without_tracking(&eq2, &item, &None, &off_by_one).unwrap());
        let ne = parse("ns <> :p").unwrap();
        assert!(evaluate_without_tracking(&ne, &item, &None, &off_by_one).unwrap());
    }

    // Equality is numeric, not textual: 1 and 1.0 are the same set member.
    #[test]
    fn test_number_set_equality_normalises_members() {
        let item = make_item(&[("ns", AttributeValue::NS(vec!["1".into(), "2".into()]))]);
        let av = vals(&[(":p", AttributeValue::NS(vec!["1.0".into(), "2.00".into()]))]);
        let eq = parse("ns = :p").unwrap();
        assert!(evaluate_without_tracking(&eq, &item, &None, &av).unwrap());
    }
}
