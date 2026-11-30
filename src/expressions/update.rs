//! UpdateExpression parsing and evaluation.
//!
//! Supports SET, REMOVE, ADD, DELETE clauses.

use crate::expressions::condition::parse_raw_path_with;
use crate::expressions::tokenizer::{
    Token, TokenSpan, TokenStream, check_redundant_parens, syntax_error_at, tokenize,
    tokenizer_syntax_error,
};
use crate::expressions::{
    MISSING_ATTRIBUTE, OPERAND_TYPE, PathElement, TrackedExpressionAttributes, check_update_parent,
    format_path_for_error, remove_path, resolve_path, resolve_path_elements, set_path,
};
use crate::types::AttributeValue;
use std::collections::HashMap;

/// Parsed update expression with all clause actions.
#[derive(Debug)]
pub struct UpdateExpr {
    pub set_actions: Vec<SetAction>,
    pub remove_actions: Vec<Vec<PathElement>>,
    pub add_actions: Vec<AddAction>,
    pub delete_actions: Vec<DeleteAction>,
    /// The clauses in the order the expression wrote them.
    pub clauses: Vec<Clause>,
}

/// One of the four clauses of an UpdateExpression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Clause {
    Set,
    Remove,
    Add,
    Delete,
}

impl UpdateExpr {
    /// Every target path, in the order the expression wrote them: clause by
    /// clause, and within a clause action by action.
    pub fn target_paths(&self) -> Vec<&Vec<PathElement>> {
        let mut paths = Vec::new();
        for clause in &self.clauses {
            match clause {
                Clause::Set => paths.extend(self.set_actions.iter().map(|action| &action.path)),
                Clause::Remove => paths.extend(&self.remove_actions),
                Clause::Add => paths.extend(self.add_actions.iter().map(|action| &action.path)),
                Clause::Delete => {
                    paths.extend(self.delete_actions.iter().map(|action| &action.path))
                }
            }
        }
        paths
    }

    /// Whether every clause is a REMOVE or a DELETE, so the update takes
    /// things away and has no value of its own to store.
    pub fn only_takes_away(&self) -> bool {
        self.set_actions.is_empty()
            && self.add_actions.is_empty()
            && !(self.remove_actions.is_empty() && self.delete_actions.is_empty())
    }
}

/// A SET action: `path = value_expr`
#[derive(Debug)]
pub struct SetAction {
    pub path: Vec<PathElement>,
    pub value: SetValue,
}

/// Value expression for SET.
#[derive(Debug)]
pub enum SetValue {
    /// Direct value or path reference
    Operand(SetOperand),
    /// `operand + operand`
    Plus(SetOperand, SetOperand),
    /// `operand - operand`
    Minus(SetOperand, SetOperand),
}

/// An operand in a SET expression.
#[derive(Debug)]
pub enum SetOperand {
    Path(Vec<PathElement>),
    ValueRef(String),
    IfNotExists(Vec<PathElement>, Box<SetOperand>),
    ListAppend(Box<SetOperand>, Box<SetOperand>),
    /// A parenthesised sub-expression, e.g. `(c - :v)`.
    Group(Box<SetValue>),
}

/// An ADD action: `path :value`
#[derive(Debug)]
pub struct AddAction {
    pub path: Vec<PathElement>,
    pub value_ref: String,
}

/// A DELETE action: `path :value`
#[derive(Debug)]
pub struct DeleteAction {
    pub path: Vec<PathElement>,
    pub value_ref: String,
}

impl UpdateExpr {
    /// The figure a standalone `UpdateItem` is held to the 400KB limit by,
    /// beside the size of the finished item.
    ///
    /// DynamoDB has been measured twice. On 9 October 2026 every statement
    /// carried a charge worked out from the request (`request_charge`). On
    /// 21 November 2026 six statements were sent again and the charge was gone
    /// from each: what held them was the finished item and the size of what
    /// their SET clauses write (`remeasured_size`).
    ///
    /// A statement answers to the later measurement only when it is one of
    /// those six. Every other statement keeps the 9 October charge whole, two
    /// plain SET clauses together included, because that is still the newest
    /// measurement of it. The charge has probably gone from those too: the
    /// sweep that prompted the second measurement found every region storing
    /// updates the charge refused. But nobody has measured which of its parts
    /// went, so they answer as they were last seen to.
    pub fn size_held_to_limit(
        &self,
        tracker: &TrackedExpressionAttributes,
    ) -> Result<usize, String> {
        match self.remeasured_size(tracker)? {
            Some(size) => Ok(size),
            None => self.request_charge(tracker),
        }
    }

    /// The size of what this statement's SET clauses write, or `None` unless
    /// it is one of the statements eu-west-2 was measured on again on
    /// 21 November 2026:
    ///
    /// ```text
    /// SET b = :s
    /// SET l[0] = :s
    /// SET c = if_not_exists(c, :s)
    /// SET c = if_not_exists(c, :s), d = if_not_exists(d, :s)
    /// SET c = if_not_exists(c, :s), d = if_not_exists(d, :n)
    /// SET b = :s, c = if_not_exists(c, :s)
    /// ```
    ///
    /// with `:s` a string and `:n` a number. Each clause counts the name of the
    /// attribute it writes to, with a `#name` placeholder counted as the name
    /// it stands for, plus the size of the value it is given, once for each
    /// use. Nothing else enters it: not the key, not a placeholder's own
    /// spelling, not the path `if_not_exists` reads, not the item's other
    /// attributes and not a value used only in the ConditionExpression. So a
    /// statement can be refused while the item it would leave stays small.
    ///
    /// The measurements varied the names, the key, the attribute
    /// `if_not_exists` reads and whether the item held other attributes. They
    /// did not vary the list index, alias a plain SET's target, or send
    /// `if_not_exists` against an item without its target; those are taken to
    /// be the same statement. A value of any other type was not sent, and
    /// sends the statement back to the 9 October charge, as does any other
    /// combination of clauses.
    fn remeasured_size(
        &self,
        tracker: &TrackedExpressionAttributes,
    ) -> Result<Option<usize>, String> {
        if !(self.add_actions.is_empty()
            && self.remove_actions.is_empty()
            && self.delete_actions.is_empty())
        {
            return Ok(None);
        }
        let (mut plain, mut indexed, mut fallbacks) = (0, 0, 0);
        let mut size = 0;
        for action in &self.set_actions {
            let Some((target, steps)) = action.path.split_first() else {
                return Ok(None);
            };
            let (value, takes_a_number) = match (steps, &action.value) {
                ([], SetValue::Operand(SetOperand::ValueRef(name))) => {
                    plain += 1;
                    (name, false)
                }
                ([PathElement::Index(_)], SetValue::Operand(SetOperand::ValueRef(name))) => {
                    indexed += 1;
                    (name, false)
                }
                ([], SetValue::Operand(SetOperand::IfNotExists(read, fallback)))
                    if read.len() == 1 =>
                {
                    let SetOperand::ValueRef(name) = fallback.as_ref() else {
                        return Ok(None);
                    };
                    fallbacks += 1;
                    (name, true)
                }
                _ => return Ok(None),
            };
            let value = tracker.resolve_value(value)?;
            match value {
                AttributeValue::S(_) => {}
                AttributeValue::N(_) if takes_a_number => {}
                _ => return Ok(None),
            }
            size += element_charge(target, tracker)? + value.size();
        }
        let sent = matches!(
            (plain, indexed, fallbacks),
            (1, 0, 0) | (0, 1, 0) | (0, 0, 1) | (0, 0, 2) | (1, 0, 1)
        );
        Ok(sent.then_some(size))
    }

    /// What DynamoDB charged a standalone `UpdateItem` for this statement on
    /// 9 October 2026, which still stands for every statement not measured
    /// since (see `size_held_to_limit`).
    ///
    /// The charge comes from the request alone. Nothing the table already
    /// stores enters it: an attribute the statement leaves alone, the rest of a
    /// map or list it writes into, the members a set already holds and the value
    /// a path operand reads are all free. Each clause is charged for its target
    /// path and for the operands it is written with, never for the value it
    /// produces:
    ///
    /// ```text
    /// statement              3 + every clause
    /// SET target = expr      19 + target + expr
    /// ADD target :v          19 + target + size of :v
    /// REMOVE target          1 + target
    /// DELETE target :v       1 + target (the members removed are free)
    ///
    /// target                 first element, plus 4 + element for each later one
    /// path operand           1, plus 14 + element for every element
    /// element                UTF-8 bytes of the resolved name, or the digits
    ///                        of a list index
    ///
    /// :v                     the value's size, at every use
    /// a + b                  34 + a + b
    /// a - b                  37 + a + b
    /// if_not_exists(p, v)    39 + path operand p + v
    /// list_append(a, b)      37 + a + b
    /// ( x )                  x
    /// ```
    ///
    /// Captured against eu-west-2 on 9 October 2026 by bisecting the update
    /// gate across 86 statements, with every accepted item read back and the
    /// next byte refused. The ConditionExpression and ReturnValues add nothing,
    /// and a `#name` placeholder is charged at the length of the name it stands
    /// for. Names and values must already be validated; one that does not
    /// resolve is an error.
    fn request_charge(&self, tracker: &TrackedExpressionAttributes) -> Result<usize, String> {
        const STATEMENT: usize = 3;
        const WRITES_A_VALUE: usize = 19;
        const CLEARS: usize = 1;

        let mut charge = STATEMENT;
        for action in &self.set_actions {
            charge += WRITES_A_VALUE
                + target_charge(&action.path, tracker)?
                + set_value_charge(&action.value, tracker)?;
        }
        for action in &self.add_actions {
            charge += WRITES_A_VALUE
                + target_charge(&action.path, tracker)?
                + tracker.resolve_value(&action.value_ref)?.size();
        }
        for path in &self.remove_actions {
            charge += CLEARS + target_charge(path, tracker)?;
        }
        for action in &self.delete_actions {
            charge += CLEARS + target_charge(&action.path, tracker)?;
        }
        Ok(charge)
    }
}

/// The length a path element counts for under either measure.
fn element_charge(
    element: &PathElement,
    tracker: &TrackedExpressionAttributes,
) -> Result<usize, String> {
    Ok(match element {
        PathElement::Attribute(name) if name.starts_with('#') => tracker.resolve_name(name)?.len(),
        PathElement::Attribute(name) => name.len(),
        PathElement::Index(index) => index.to_string().len(),
    })
}

/// A path the statement writes to: its first element, then four bytes plus
/// the element for each step after it.
fn target_charge(
    path: &[PathElement],
    tracker: &TrackedExpressionAttributes,
) -> Result<usize, String> {
    const STEP: usize = 4;
    let mut charge = 0;
    for (i, element) in path.iter().enumerate() {
        charge += element_charge(element, tracker)? + if i == 0 { 0 } else { STEP };
    }
    Ok(charge)
}

/// A path the statement reads from. Charged for the path alone; the value it
/// reads is free.
fn path_operand_charge(
    path: &[PathElement],
    tracker: &TrackedExpressionAttributes,
) -> Result<usize, String> {
    const OPERAND: usize = 1;
    const STEP: usize = 14;
    let mut charge = OPERAND;
    for element in path {
        charge += STEP + element_charge(element, tracker)?;
    }
    Ok(charge)
}

fn set_value_charge(
    value: &SetValue,
    tracker: &TrackedExpressionAttributes,
) -> Result<usize, String> {
    const PLUS: usize = 34;
    const MINUS: usize = 37;
    const IF_NOT_EXISTS: usize = 39;
    const LIST_APPEND: usize = 37;

    // The value is read left to right through a list of what is still to
    // come, so its charge costs the same stack however deeply it nests.
    enum Part<'a> {
        Value(&'a SetValue),
        Operand(&'a SetOperand),
    }
    let mut charge = 0;
    let mut pending = vec![Part::Value(value)];
    while let Some(part) = pending.pop() {
        match part {
            Part::Value(SetValue::Operand(operand)) => pending.push(Part::Operand(operand)),
            Part::Value(SetValue::Plus(a, b)) => {
                charge += PLUS;
                pending.push(Part::Operand(b));
                pending.push(Part::Operand(a));
            }
            Part::Value(SetValue::Minus(a, b)) => {
                charge += MINUS;
                pending.push(Part::Operand(b));
                pending.push(Part::Operand(a));
            }
            Part::Operand(SetOperand::Path(path)) => charge += path_operand_charge(path, tracker)?,
            Part::Operand(SetOperand::ValueRef(name)) => {
                charge += tracker.resolve_value(name)?.size()
            }
            Part::Operand(SetOperand::IfNotExists(path, fallback)) => {
                charge += IF_NOT_EXISTS + path_operand_charge(path, tracker)?;
                pending.push(Part::Operand(fallback));
            }
            Part::Operand(SetOperand::ListAppend(a, b)) => {
                charge += LIST_APPEND;
                pending.push(Part::Operand(b));
                pending.push(Part::Operand(a));
            }
            Part::Operand(SetOperand::Group(inner)) => pending.push(Part::Value(inner)),
        }
    }
    Ok(charge)
}

/// Parse an UpdateExpression string.
pub fn parse(expr: &str) -> Result<UpdateExpr, String> {
    let invalid = |message: String| format!("Invalid UpdateExpression: {message}");
    // Prefix the size error like every other UpdateExpression error; real
    // DynamoDB returns "Invalid UpdateExpression: Expression size has exceeded
    // the maximum allowed size". Confirmed against real DynamoDB (eu-west-2).
    super::check_expression_size(expr).map_err(invalid)?;
    let tokens = match tokenize(expr) {
        Ok(tokens) => tokens,
        Err(err) => {
            // A character the tokenizer can't read (a stray `!`, or a number
            // outside brackets) is reported in the same shape as a grammar
            // fault. A grammar fault at an earlier token comes first, as the
            // expression is read in order: `l[-1]` is refused at the `-` and
            // `l[1.5]` at the `.`, ahead of the number after each (captured
            // eu-west-2 and us-west-2, 2026-11-29).
            let read = tokenize(&expr[..err.position]).unwrap_or_default();
            let mut spans: Vec<TokenSpan> = read.iter().map(|(_, span)| *span).collect();
            let read_len = spans.len();
            let mut stream = TokenStream::new(read);
            if let Err(Fault::Syntax) = parse_clauses(&mut stream)
                && stream.pos() < read_len
            {
                spans.push(TokenSpan::new(err.position, err.bad_len));
                return Err(invalid(syntax_error_at(expr, &spans, stream.pos())));
            }
            return Err(invalid(tokenizer_syntax_error(expr, &err)));
        }
    };
    // `SET n = ((:v))`: parentheses around nothing but another pair, refused
    // as in a condition (captured eu-west-2, 2026-11-29).
    check_redundant_parens(&tokens).map_err(invalid)?;
    let mut stream = TokenStream::new(tokens);
    let parsed = match parse_clauses(&mut stream) {
        Ok(parsed) => parsed,
        Err(Fault::Syntax) => return Err(invalid(stream.syntax_error(expr))),
        Err(Fault::Message(message)) => return Err(message),
    };
    refuse_nested_list_append(&parsed)?;
    Ok(parsed)
}

/// Why the clauses of an UpdateExpression don't parse.
enum Fault {
    /// A grammar fault at the token the stream is stopped at, or at its end.
    Syntax,
    /// A refusal in words of its own, `Invalid UpdateExpression: ` included.
    Message(String),
}

/// A clause parser's error. A grammar failure ("Expected ...") leaves the
/// stream on the offending token and becomes DynamoDB's `token: ..., near:
/// ...` form; anything else keeps its own wording.
fn clause_fault(err: String) -> Fault {
    if err.starts_with("Expected ") {
        Fault::Syntax
    } else {
        Fault::Message(wrap_syntax_error(err))
    }
}

/// The clauses of an UpdateExpression, each of SET, REMOVE, ADD and DELETE at
/// most once and in any order.
fn parse_clauses(stream: &mut TokenStream) -> Result<UpdateExpr, Fault> {
    // Whitespace alone has no clause, and is refused at its end rather than
    // read as an update that changes nothing (captured eu-west-2 and
    // us-east-1, 2026-10-10). The caller refuses an empty string before this.
    if stream.at_end() {
        return Err(Fault::Syntax);
    }

    let mut set_actions = Vec::new();
    let mut remove_actions = Vec::new();
    let mut add_actions = Vec::new();
    let mut delete_actions = Vec::new();
    let mut clauses: Vec<Clause> = Vec::new();
    let mut too_deep = false;

    while let Some(token) = stream.peek() {
        let (clause, keyword) = match token {
            Token::Set => (Clause::Set, "SET"),
            Token::Remove => (Clause::Remove, "REMOVE"),
            Token::Add => (Clause::Add, "ADD"),
            Token::Delete => (Clause::Delete, "DELETE"),
            // A token where SET, REMOVE, ADD or DELETE was required, at the
            // start or after a complete clause.
            _ => return Err(Fault::Syntax),
        };
        if clauses.contains(&clause) {
            return Err(Fault::Message(format!(
                "Invalid UpdateExpression: The \"{keyword}\" section can only be used once in an update expression;"
            )));
        }
        clauses.push(clause);
        stream.next();
        match clause {
            Clause::Set => parse_set_clause(stream, &mut set_actions, &mut too_deep),
            Clause::Remove => parse_remove_clause(stream, &mut remove_actions),
            Clause::Add => parse_add_clause(stream, &mut add_actions),
            Clause::Delete => parse_delete_clause(stream, &mut delete_actions),
        }
        .map_err(clause_fault)?;
    }

    // Reported once the whole expression has been read, so a syntax error
    // anywhere in it comes first.
    if too_deep {
        return Err(Fault::Message(format!(
            "Invalid UpdateExpression: The expression is nested too deeply; \
             maximum depth: {MAX_SET_NESTING}"
        )));
    }

    Ok(UpdateExpr {
        set_actions,
        remove_actions,
        add_actions,
        delete_actions,
        clauses,
    })
}

/// A document path in an UpdateExpression. A list index is held to
/// 2,147,483,647, the largest DynamoDB reads; one more is refused by name
/// before the item is looked at (captured eu-west-2 and us-west-2,
/// 2026-11-29, for a SET target, a REMOVE target and a path a SET reads).
fn parse_raw_path(stream: &mut TokenStream) -> Result<Vec<PathElement>, String> {
    parse_raw_path_with(stream, |number| match number.parse::<usize>() {
        Ok(index) if index <= i32::MAX as usize => Ok(index),
        // Every character is a decimal numeral, so a number that doesn't
        // parse is one too large to hold.
        _ => Err(format!(
            "Invalid UpdateExpression: List index is not within the allowable range; \
             index: [{number}]"
        )),
    })
}

/// Refuse `list_append(list_append(a, b), c)`: a `list_append` cannot be the
/// first operand of another (captured eu-west-2, 2026-11-29).
/// `list_append(if_not_exists(a, b), c)` is fine.
fn refuse_nested_list_append(expr: &UpdateExpr) -> Result<(), String> {
    fn value_nests(value: &SetValue) -> bool {
        match value {
            SetValue::Operand(operand) => operand_nests(operand),
            SetValue::Plus(left, right) | SetValue::Minus(left, right) => {
                operand_nests(left) || operand_nests(right)
            }
        }
    }
    fn operand_nests(operand: &SetOperand) -> bool {
        match operand {
            SetOperand::Path(_) | SetOperand::ValueRef(_) => false,
            SetOperand::IfNotExists(_, default) => operand_nests(default),
            SetOperand::ListAppend(first, second) => {
                matches!(**first, SetOperand::ListAppend(..))
                    || operand_nests(first)
                    || operand_nests(second)
            }
            SetOperand::Group(inner) => value_nests(inner),
        }
    }
    if expr
        .set_actions
        .iter()
        .any(|action| value_nests(&action.value))
    {
        return Err(
            "Invalid UpdateExpression: The function is not allowed to be used this way in an \
             expression; function: list_append"
                .to_string(),
        );
    }
    Ok(())
}

/// Wrap a sub-parser error with the standard syntax error prefix,
/// unless it already has a recognised higher-level prefix.
fn wrap_syntax_error(err: String) -> String {
    if err.starts_with("Invalid UpdateExpression:") {
        err
    } else if err.starts_with("Attribute name is a reserved keyword") {
        format!("Invalid UpdateExpression: {err}")
    } else {
        format!("Invalid UpdateExpression: Syntax error; {err}")
    }
}

/// Walk an UpdateExpr and track all attribute name and value references
/// without actually evaluating or modifying any item. This is used for
/// pre-validation: checking that all referenced names/values are defined,
/// and detecting unused names/values.
pub fn track_references(
    expr: &UpdateExpr,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    for action in &expr.set_actions {
        track_path_refs(&action.path, tracker)?;
        track_set_value_refs(&action.value, tracker)?;
    }
    for path in &expr.remove_actions {
        track_path_refs(path, tracker)?;
    }
    for action in &expr.add_actions {
        track_path_refs(&action.path, tracker)?;
        let val = tracker.resolve_value(&action.value_ref)?;
        // Validate ADD operand type statically
        validate_add_type(val)?;
    }
    for action in &expr.delete_actions {
        track_path_refs(&action.path, tracker)?;
        let val = tracker.resolve_value(&action.value_ref)?;
        validate_delete_type(val)?;
    }

    // Static type validation for SET value expressions
    for action in &expr.set_actions {
        validate_set_value_types(&action.value, tracker)?;
    }

    check_target_overlaps(expr, tracker)
}

/// Resolve every name and value a REMOVE or DELETE clause refers to, in the
/// order [`apply`] resolves them, for a caller that skips `apply` because
/// there is no item to take anything away from.
pub(crate) fn resolve_takeaway_references(
    expr: &UpdateExpr,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    for action in &expr.delete_actions {
        track_path_refs(&action.path, tracker)?;
        tracker.resolve_value(&action.value_ref)?;
    }
    for path in &expr.remove_actions {
        track_path_refs(path, tracker)?;
    }
    Ok(())
}

/// Refuse an expression whose DELETE clause has an operand that is not a set,
/// on its own, for a caller that does not run [`track_references`]. A value
/// the request does not define is left for the caller's own reference checks.
pub(crate) fn validate_delete_operands(
    expr: &UpdateExpr,
    values: Option<&HashMap<String, AttributeValue>>,
) -> Result<(), String> {
    for action in &expr.delete_actions {
        if let Some(val) = values.and_then(|values| values.get(&action.value_ref)) {
            validate_delete_type(val)?;
        }
    }
    Ok(())
}

/// Refuse a DELETE operand that is not a set, the one type DELETE takes. The
/// operand is judged from the request alone, so the refusal is the same
/// whatever the key holds: a set, an item without the attribute, or no item at
/// all (captured on UpdateItem in eu-west-2 and us-west-2, 2026-11-30, for each
/// of those and for every operand type).
fn validate_delete_type(val: &AttributeValue) -> Result<(), String> {
    if is_delete_operand(val) {
        return Ok(());
    }
    Err(format!(
        "Invalid UpdateExpression: Incorrect operand type for operator or function; \
         operator: DELETE, operand type: {}, typeSet: ALLOWED_FOR_DELETE_OPERAND",
        add_operand_type_name(val)
    ))
}

/// Refuse an update whose target paths overlap or conflict, as DynamoDB does
/// on UpdateItem and on a TransactWriteItems Update (captured eu-west-2 and
/// us-east-1, 2026-10-09). Names resolve through `tracker`; no value is read.
pub fn check_target_overlaps(
    expr: &UpdateExpr,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    let paths: Vec<Vec<PathElement>> = expr
        .target_paths()
        .into_iter()
        .map(|path| resolve_tracked_path(path, tracker))
        .collect();
    check_path_overlaps(&paths).map_err(|message| format!("Invalid UpdateExpression: {message}"))
}

/// Validate that an ADD operand has a compatible type.
fn validate_add_type(val: &crate::types::AttributeValue) -> Result<(), String> {
    use crate::types::AttributeValue;
    match val {
        AttributeValue::N(_)
        | AttributeValue::SS(_)
        | AttributeValue::NS(_)
        | AttributeValue::BS(_) => Ok(()),
        _ => Err(format!(
            "Invalid UpdateExpression: Incorrect operand type for operator or function; \
             operator: ADD, operand type: {}, typeSet: ALLOWED_FOR_ADD_OPERAND",
            add_operand_type_name(val)
        )),
    }
}

/// Whether a value is one DELETE can take from a set: a set itself.
fn is_delete_operand(val: &crate::types::AttributeValue) -> bool {
    use crate::types::AttributeValue;
    matches!(
        val,
        AttributeValue::SS(_) | AttributeValue::NS(_) | AttributeValue::BS(_)
    )
}

/// How ADD's and DELETE's refusals name an operand's type: spelled out, with
/// binary as `Binary` (eu-west-2, 18 October 2026). The other operators use the
/// short codes of `AttributeValue::type_name`.
fn add_operand_type_name(val: &crate::types::AttributeValue) -> &'static str {
    use crate::types::AttributeValue;
    match val {
        AttributeValue::S(_) => "STRING",
        AttributeValue::N(_) => "NUMBER",
        AttributeValue::B(_) => "Binary",
        AttributeValue::BOOL(_) => "BOOL",
        AttributeValue::NULL(_) => "NULL",
        AttributeValue::SS(_) => "SS",
        AttributeValue::NS(_) => "NS",
        AttributeValue::BS(_) => "BS",
        AttributeValue::L(_) => "LIST",
        AttributeValue::M(_) => "MAP",
    }
}

/// Validate types for SET value expressions (arithmetic, list_append).
fn validate_set_value_types(
    value: &SetValue,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    match value {
        SetValue::Operand(op) => validate_set_operand_types(op, tracker),
        SetValue::Plus(left, right) => {
            validate_arithmetic_operand(left, "+", tracker)?;
            validate_arithmetic_operand(right, "+", tracker)
        }
        SetValue::Minus(left, right) => {
            validate_arithmetic_operand(left, "-", tracker)?;
            validate_arithmetic_operand(right, "-", tracker)
        }
    }
}

/// Validate that an operand used in + or - is a number (if it's a value ref).
fn validate_arithmetic_operand(
    operand: &SetOperand,
    op: &str,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    use crate::types::AttributeValue;
    match operand {
        SetOperand::ValueRef(name) => {
            let val = tracker.resolve_value(name)?;
            if !matches!(val, AttributeValue::N(_)) {
                return Err(format!(
                    "Invalid UpdateExpression: Incorrect operand type for operator or function; \
                     operator or function: {op}, operand type: {}",
                    val.type_name()
                ));
            }
            Ok(())
        }
        SetOperand::IfNotExists(_, default) => validate_set_operand_types(default, tracker),
        SetOperand::ListAppend(a, b) => {
            validate_list_append_operand(a, tracker)?;
            validate_list_append_operand(b, tracker)
        }
        SetOperand::Path(_) => Ok(()), // Path types checked at runtime
        // A parenthesised group resolves to a number at runtime; validate its
        // inner expression but leave the numeric check to evaluation.
        SetOperand::Group(inner) => validate_set_value_types(inner, tracker),
    }
}

/// Validate types for a set operand (recursively).
fn validate_set_operand_types(
    operand: &SetOperand,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    match operand {
        SetOperand::ListAppend(a, b) => {
            validate_list_append_operand(a, tracker)?;
            validate_list_append_operand(b, tracker)
        }
        SetOperand::IfNotExists(_, default) => validate_set_operand_types(default, tracker),
        SetOperand::Group(inner) => validate_set_value_types(inner, tracker),
        _ => Ok(()),
    }
}

/// Validate a list_append operand is a list if it's a value ref.
fn validate_list_append_operand(
    operand: &SetOperand,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    use crate::types::AttributeValue;
    if let SetOperand::ValueRef(name) = operand {
        let val = tracker.resolve_value(name)?;
        if !matches!(val, AttributeValue::L(_)) {
            return Err(format!(
                "Invalid UpdateExpression: Incorrect operand type for operator or function; \
                 operator or function: list_append, operand type: {}",
                val.type_name()
            ));
        }
    }
    Ok(())
}

/// Resolve path elements to their final names (expanding #name refs).
fn resolve_tracked_path(
    path: &[PathElement],
    tracker: &TrackedExpressionAttributes,
) -> Vec<PathElement> {
    path.iter()
        .map(|elem| {
            if let PathElement::Attribute(name) = elem
                && name.starts_with('#')
                && let Ok(resolved) = tracker.resolve_name(name)
            {
                return PathElement::Attribute(resolved);
            }
            elem.clone()
        })
        .collect()
}

/// Check for overlapping or conflicting document paths, naming the two in the
/// order they were written (captured eu-west-2 and us-east-1, 2026-10-09).
///
/// Two paths overlap if one is a prefix of the other (e.g., `a.b` and `a.b.c`).
/// Two paths conflict if they share elements but diverge in type at the same
/// position (e.g., `a[3].c` and `a.c[3]`).
/// Two paths of one update that overlap, in DynamoDB's words without the
/// `Invalid UpdateExpression: ` lead that UpdateItem puts in front. The earlier
/// of the two in `paths` is `path one`.
pub(crate) fn check_path_overlaps(paths: &[Vec<PathElement>]) -> Result<(), String> {
    for i in 0..paths.len() {
        for j in (i + 1)..paths.len() {
            let a = &paths[i];
            let b = &paths[j];
            let min_len = a.len().min(b.len());

            // Check common prefix length
            let mut common = 0;
            for k in 0..min_len {
                if a[k] == b[k] {
                    common += 1;
                } else {
                    break;
                }
            }

            if common == 0 {
                continue;
            }

            // If one path is a prefix of the other, they overlap
            if common == a.len() || common == b.len() {
                return Err(format!(
                    "Two document paths overlap with each other; \
                     must remove or rewrite one of these paths; \
                     path one: {}, path two: {}",
                    format_path_for_error(a),
                    format_path_for_error(b)
                ));
            }

            // If paths share a prefix but diverge, they conflict
            if common > 0 && common < min_len && a == b {
                return Err(format!(
                    "Two document paths conflict with each other; \
                     must remove or rewrite one of these paths; \
                     path one: {}, path two: {}",
                    format_path_for_error(a),
                    format_path_for_error(b)
                ));
            }
        }
    }
    Ok(())
}

fn track_path_refs(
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

fn track_set_value_refs(
    value: &SetValue,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    match value {
        SetValue::Operand(op) => track_set_operand_refs(op, tracker),
        SetValue::Plus(left, right) | SetValue::Minus(left, right) => {
            track_set_operand_refs(left, tracker)?;
            track_set_operand_refs(right, tracker)
        }
    }
}

fn track_set_operand_refs(
    operand: &SetOperand,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    match operand {
        SetOperand::Path(path) => track_path_refs(path, tracker),
        SetOperand::ValueRef(name) => {
            tracker.resolve_value(name)?;
            Ok(())
        }
        SetOperand::IfNotExists(path, default) => {
            track_path_refs(path, tracker)?;
            track_set_operand_refs(default, tracker)
        }
        SetOperand::ListAppend(a, b) => {
            track_set_operand_refs(a, tracker)?;
            track_set_operand_refs(b, tracker)
        }
        SetOperand::Group(inner) => track_set_value_refs(inner, tracker),
    }
}

/// Apply an update expression to an item (mutating it in place), tracking attribute usage.
pub fn apply(
    item: &mut HashMap<String, AttributeValue>,
    expr: &UpdateExpr,
    tracker: &TrackedExpressionAttributes,
) -> Result<(), String> {
    // Process SET actions.
    //
    // Every SET right-hand side is evaluated against the pre-update image, so
    // that `SET a = :v, b = a` gives `b` the OLD value of `a` rather than the
    // value assigned to `a` earlier in the same expression. DynamoDB applies
    // the whole expression to the item as it appeared before the update, so all
    // reads see the original snapshot. (Overlapping target paths are rejected by
    // `check_path_overlaps`, so no SET can legitimately read another's output.)
    let snapshot = item.clone();

    // An ADD or DELETE whose operand does not fit what is stored is refused
    // before any path is applied, so it wins over a bad path in a SET or REMOVE
    // of the same expression (eu-west-2, 18 October 2026).
    for action in &expr.add_actions {
        let path = resolve_path_elements(&action.path, tracker)?;
        let add_val = tracker.resolve_value(&action.value_ref)?;
        if !add_fits(resolve_path(&snapshot, &path).as_ref(), add_val) {
            return Err(OPERAND_TYPE.to_string());
        }
    }
    for action in &expr.delete_actions {
        let path = resolve_path_elements(&action.path, tracker)?;
        let del_val = tracker.resolve_value(&action.value_ref)?;
        if !delete_fits(resolve_path(&snapshot, &path).as_ref(), del_val) {
            return Err(OPERAND_TYPE.to_string());
        }
    }

    // SET, ADD and DELETE write in path order, whichever clause they come
    // from. Every index means what it meant in the item as it was: a SET or
    // ADD past the end of a list appends, and the appends land in the order of
    // their indexes, while an ADD or DELETE at an index the list did not reach
    // never sees an element another clause appended (eu-west-2 and us-east-1,
    // 9, 18 and 20 October 2026). Writing in path order gives exactly that,
    // because an append only ever adds past the original end. Every SET value
    // is already worked out from the snapshot and no two targets overlap, so
    // the order changes nothing else.
    enum Write<'v> {
        Set(AttributeValue),
        Add(&'v AttributeValue),
        Delete(&'v AttributeValue),
    }
    let mut writes = Vec::with_capacity(
        expr.set_actions.len() + expr.add_actions.len() + expr.delete_actions.len(),
    );
    for action in &expr.set_actions {
        let resolved_path = resolve_path_elements(&action.path, tracker)?;
        let value = evaluate_set_value(&action.value, &snapshot, tracker)?;
        writes.push((resolved_path, Write::Set(value)));
    }
    for action in &expr.add_actions {
        let resolved_path = resolve_path_elements(&action.path, tracker)?;
        writes.push((
            resolved_path,
            Write::Add(tracker.resolve_value(&action.value_ref)?),
        ));
    }
    for action in &expr.delete_actions {
        let resolved_path = resolve_path_elements(&action.path, tracker)?;
        writes.push((
            resolved_path,
            Write::Delete(tracker.resolve_value(&action.value_ref)?),
        ));
    }
    writes.sort_by(|(a, _), (b, _)| compare_paths(a, b));

    // A DELETE that empties a set takes the set out with the REMOVEs, so that
    // an emptied element of a list does not move the elements after it.
    let mut removals = Vec::with_capacity(expr.remove_actions.len());
    for (path, write) in writes {
        match write {
            Write::Set(value) => set_path(item, &path, value)?,
            Write::Add(value) => apply_add(item, &path, value).map_err(operand_or_path_error)?,
            Write::Delete(value) => {
                if apply_delete(item, &path, value).map_err(operand_or_path_error)? {
                    removals.push(path);
                }
            }
        }
    }

    // REMOVE goes last, highest path first, so that taking out `l[0]` does not
    // move the element that `l[1]` or `l[1].x` names. A path the item did not
    // have is left alone, even where an append has since put an element there;
    // its parent must still be one the item had (eu-west-2, 18 and 20 October
    // 2026).
    for path in &expr.remove_actions {
        let path = resolve_path_elements(path, tracker)?;
        if resolve_path(&snapshot, &path).is_some() {
            removals.push(path);
        } else {
            check_update_parent(&snapshot, &path)?;
        }
    }
    removals.sort_by(|a, b| compare_paths(b, a));
    for path in removals {
        remove_path(item, &path)?;
    }

    Ok(())
}

/// Why an ADD or DELETE could not be applied. A path that cannot be stepped
/// through is the document-path error; an operand that does not fit what is
/// stored is the data-type error, whatever its own wording.
enum UpdateFailure {
    Path(String),
    Operand(String),
    /// An ADD whose sum is a number DynamoDB can't hold.
    Overflow,
}

impl UpdateFailure {
    /// The failure's own message, for the legacy `AttributeUpdates` callers.
    fn into_message(self) -> String {
        match self {
            UpdateFailure::Path(message) | UpdateFailure::Operand(message) => message,
            UpdateFailure::Overflow => NUMBER_OVERFLOW.to_string(),
        }
    }
}

/// An ADD or DELETE failure as an expression's caller sees it.
fn operand_or_path_error(failure: UpdateFailure) -> String {
    match failure {
        UpdateFailure::Path(message) => message,
        UpdateFailure::Operand(_) => OPERAND_TYPE.to_string(),
        UpdateFailure::Overflow => NUMBER_OVERFLOW.to_string(),
    }
}

/// DynamoDB's refusal of a sum it can't hold.
const NUMBER_OVERFLOW: &str =
    "Number overflow. Attempting to store a number with magnitude larger than supported range";

/// The result of a SET `+` or `-`, or of an ADD, as the number to store, or
/// `None` when it needs more than 38 significant digits. DynamoDB calls that
/// an overflow, as it does a sum past the number range: 38 nines plus 2, by
/// SET or by ADD (captured eu-west-2, 2026-11-29). 38 nines
/// plus 1 is `1` and 38 zeros, one significant digit, and is stored. A sum
/// past the range itself is refused in the same words when the finished item
/// is checked.
fn sum_as_number(total: &bigdecimal::BigDecimal) -> Option<AttributeValue> {
    let (unscaled, _) = total.normalized().as_bigint_and_exponent();
    if unscaled.magnitude().to_string().len() > 38 {
        return None;
    }
    Some(AttributeValue::N(format_number(total)))
}

/// Whether ADD can apply `add_val` to `existing`: a number to a number, a set
/// to a set of its kind, a list to a list, any of these to an absent attribute.
fn add_fits(existing: Option<&AttributeValue>, add_val: &AttributeValue) -> bool {
    use AttributeValue::{BS, L, N, NS, SS};
    matches!(
        (existing, add_val),
        (Some(N(_)) | None, N(_))
            | (Some(SS(_)) | None, SS(_))
            | (Some(NS(_)) | None, NS(_))
            | (Some(BS(_)) | None, BS(_))
            | (Some(L(_)) | None, L(_))
    )
}

/// Whether DELETE can apply `del_val` to `existing`: a set to a set of its
/// kind, or anything to an absent attribute, which it leaves alone.
fn delete_fits(existing: Option<&AttributeValue>, del_val: &AttributeValue) -> bool {
    use AttributeValue::{BS, NS, SS};
    matches!(
        (existing, del_val),
        (None, _) | (Some(SS(_)), SS(_)) | (Some(NS(_)), NS(_)) | (Some(BS(_)), BS(_))
    )
}

/// Order two resolved paths element by element, with list indexes compared as
/// numbers.
pub(crate) fn compare_paths(a: &[PathElement], b: &[PathElement]) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    for (x, y) in a.iter().zip(b) {
        let order = match (x, y) {
            (PathElement::Attribute(x), PathElement::Attribute(y)) => x.cmp(y),
            (PathElement::Index(x), PathElement::Index(y)) => x.cmp(y),
            (PathElement::Attribute(_), PathElement::Index(_)) => Ordering::Less,
            (PathElement::Index(_), PathElement::Attribute(_)) => Ordering::Greater,
        };
        if order != Ordering::Equal {
            return order;
        }
    }
    a.len().cmp(&b.len())
}

// ---------------------------------------------------------------------------
// SET value evaluation
// ---------------------------------------------------------------------------

fn evaluate_set_value(
    value: &SetValue,
    item: &HashMap<String, AttributeValue>,
    tracker: &TrackedExpressionAttributes,
) -> Result<AttributeValue, String> {
    // The value is worked through as a list of steps and a list of results,
    // in the order one call per level would take them: an operand before the
    // one to its right, and both before the operator or function that joins
    // them. Evaluating it costs the same stack however deeply it nests.
    enum Step<'a> {
        Value(&'a SetValue),
        Operand(&'a SetOperand),
        Add,
        Subtract,
        Append,
    }
    fn taken(results: &mut Vec<AttributeValue>) -> AttributeValue {
        results
            .pop()
            .expect("every operand leaves its value before the step that joins it")
    }

    let mut steps = vec![Step::Value(value)];
    let mut results: Vec<AttributeValue> = Vec::new();
    while let Some(step) = steps.pop() {
        match step {
            Step::Value(SetValue::Operand(operand)) => steps.push(Step::Operand(operand)),
            Step::Value(SetValue::Plus(left, right)) => {
                steps.push(Step::Add);
                steps.push(Step::Operand(right));
                steps.push(Step::Operand(left));
            }
            Step::Value(SetValue::Minus(left, right)) => {
                steps.push(Step::Subtract);
                steps.push(Step::Operand(right));
                steps.push(Step::Operand(left));
            }
            Step::Operand(SetOperand::Path(path)) => {
                let resolved = resolve_path_elements(path, tracker)?;
                results.push(
                    resolve_path(item, &resolved).ok_or_else(|| MISSING_ATTRIBUTE.to_string())?,
                );
            }
            Step::Operand(SetOperand::ValueRef(name)) => {
                results.push(tracker.resolve_value(name)?.clone())
            }
            Step::Operand(SetOperand::IfNotExists(path, default)) => {
                let resolved = resolve_path_elements(path, tracker)?;
                match resolve_path(item, &resolved) {
                    Some(existing) => results.push(existing),
                    None => steps.push(Step::Operand(default)),
                }
            }
            Step::Operand(SetOperand::ListAppend(list1, list2)) => {
                steps.push(Step::Append);
                steps.push(Step::Operand(list2));
                steps.push(Step::Operand(list1));
            }
            Step::Operand(SetOperand::Group(inner)) => steps.push(Step::Value(inner)),
            Step::Add | Step::Subtract => {
                let rv = taken(&mut results);
                let lv = taken(&mut results);
                results.push(set_arithmetic(&lv, &rv, matches!(step, Step::Add))?);
            }
            Step::Append => {
                let v2 = taken(&mut results);
                let v1 = taken(&mut results);
                match (v1, v2) {
                    (AttributeValue::L(mut a), AttributeValue::L(b)) => {
                        a.extend(b);
                        results.push(AttributeValue::L(a));
                    }
                    _ => return Err(OPERAND_TYPE.to_string()),
                }
            }
        }
    }
    Ok(taken(&mut results))
}

/// `left + right`, or `left - right` when `add` is false: two numbers, or the
/// operand type refusal, or the overflow refusal for a result DynamoDB can't
/// hold.
fn set_arithmetic(
    left: &AttributeValue,
    right: &AttributeValue,
    add: bool,
) -> Result<AttributeValue, String> {
    match (left, right) {
        (AttributeValue::N(a), AttributeValue::N(b)) => {
            use bigdecimal::BigDecimal;
            use std::str::FromStr;
            let da = BigDecimal::from_str(a).map_err(|_| format!("Invalid number: {a}"))?;
            let db = BigDecimal::from_str(b).map_err(|_| format!("Invalid number: {b}"))?;
            let result = if add { &da + &db } else { &da - &db };
            sum_as_number(&result).ok_or_else(|| NUMBER_OVERFLOW.to_string())
        }
        _ => Err(OPERAND_TYPE.to_string()),
    }
}

// ---------------------------------------------------------------------------
// ADD action
// ---------------------------------------------------------------------------

/// Public wrapper for use by legacy `AttributeUpdates` support.
pub fn apply_add_public(
    item: &mut HashMap<String, AttributeValue>,
    path: &[PathElement],
    add_val: &AttributeValue,
) -> Result<(), String> {
    apply_add(item, path, add_val).map_err(UpdateFailure::into_message)
}

fn apply_add(
    item: &mut HashMap<String, AttributeValue>,
    path: &[PathElement],
    add_val: &AttributeValue,
) -> Result<(), UpdateFailure> {
    let existing = resolve_path(item, path);

    match (existing, add_val) {
        // Number: add to existing number or create
        (Some(AttributeValue::N(existing_n)), AttributeValue::N(add_n)) => {
            use bigdecimal::BigDecimal;
            use std::str::FromStr;
            let de = BigDecimal::from_str(&existing_n)
                .map_err(|_| UpdateFailure::Operand(format!("Invalid number: {existing_n}")))?;
            let da = BigDecimal::from_str(add_n)
                .map_err(|_| UpdateFailure::Operand(format!("Invalid number: {add_n}")))?;
            let sum = sum_as_number(&(&de + &da)).ok_or(UpdateFailure::Overflow)?;
            set_path(item, path, sum).map_err(UpdateFailure::Path)
        }
        (None, AttributeValue::N(_)) => {
            // Create with the provided value
            set_path(item, path, add_val.clone()).map_err(UpdateFailure::Path)
        }

        // String set: union
        (Some(AttributeValue::SS(mut existing_set)), AttributeValue::SS(add_set)) => {
            for s in add_set {
                if !existing_set.contains(s) {
                    existing_set.push(s.clone());
                }
            }
            set_path(item, path, AttributeValue::SS(existing_set)).map_err(UpdateFailure::Path)
        }
        (None, AttributeValue::SS(_)) => {
            set_path(item, path, add_val.clone()).map_err(UpdateFailure::Path)
        }

        // Number set: union
        (Some(AttributeValue::NS(mut existing_set)), AttributeValue::NS(add_set)) => {
            for n in add_set {
                if !existing_set.contains(n) {
                    existing_set.push(n.clone());
                }
            }
            set_path(item, path, AttributeValue::NS(existing_set)).map_err(UpdateFailure::Path)
        }
        (None, AttributeValue::NS(_)) => {
            set_path(item, path, add_val.clone()).map_err(UpdateFailure::Path)
        }

        // Binary set: union
        (Some(AttributeValue::BS(mut existing_set)), AttributeValue::BS(add_set)) => {
            for b in add_set {
                if !existing_set.contains(b) {
                    existing_set.push(b.clone());
                }
            }
            set_path(item, path, AttributeValue::BS(existing_set)).map_err(UpdateFailure::Path)
        }
        (None, AttributeValue::BS(_)) => {
            set_path(item, path, add_val.clone()).map_err(UpdateFailure::Path)
        }

        // List: append elements (legacy AttributeUpdates behaviour)
        (Some(AttributeValue::L(mut existing_list)), AttributeValue::L(add_list)) => {
            existing_list.extend(add_list.iter().cloned());
            set_path(item, path, AttributeValue::L(existing_list)).map_err(UpdateFailure::Path)
        }
        (None, AttributeValue::L(_)) => {
            set_path(item, path, add_val.clone()).map_err(UpdateFailure::Path)
        }

        _ => Err(UpdateFailure::Operand(
            "Type mismatch for attribute to update".to_string(),
        )),
    }
}

// ---------------------------------------------------------------------------
// DELETE action
// ---------------------------------------------------------------------------

/// Public wrapper for use by legacy `AttributeUpdates` support.
pub fn apply_delete_public(
    item: &mut HashMap<String, AttributeValue>,
    path: &[PathElement],
    del_val: &AttributeValue,
) -> Result<(), String> {
    if apply_delete(item, path, del_val).map_err(UpdateFailure::into_message)? {
        remove_path(item, path)?;
    }
    Ok(())
}

/// Take `del_val`'s members out of the set at `path`. Returns whether the set
/// is left empty, in which case the caller takes the attribute out.
fn apply_delete(
    item: &mut HashMap<String, AttributeValue>,
    path: &[PathElement],
    del_val: &AttributeValue,
) -> Result<bool, UpdateFailure> {
    check_update_parent(item, path).map_err(UpdateFailure::Path)?;
    let existing = resolve_path(item, path);

    match (existing, del_val) {
        (Some(AttributeValue::SS(existing_set)), AttributeValue::SS(del_set)) => {
            let new_set: Vec<String> = existing_set
                .into_iter()
                .filter(|s| !del_set.contains(s))
                .collect();
            if new_set.is_empty() {
                return Ok(true);
            }
            set_path(item, path, AttributeValue::SS(new_set)).map_err(UpdateFailure::Path)?;
            Ok(false)
        }
        (Some(AttributeValue::NS(existing_set)), AttributeValue::NS(del_set)) => {
            let new_set: Vec<String> = existing_set
                .into_iter()
                .filter(|n| !del_set.contains(n))
                .collect();
            if new_set.is_empty() {
                return Ok(true);
            }
            set_path(item, path, AttributeValue::NS(new_set)).map_err(UpdateFailure::Path)?;
            Ok(false)
        }
        (Some(AttributeValue::BS(existing_set)), AttributeValue::BS(del_set)) => {
            let new_set: Vec<Vec<u8>> = existing_set
                .into_iter()
                .filter(|b| !del_set.contains(b))
                .collect();
            if new_set.is_empty() {
                return Ok(true);
            }
            set_path(item, path, AttributeValue::BS(new_set)).map_err(UpdateFailure::Path)?;
            Ok(false)
        }
        (None, _) => Ok(false), // Nothing to delete from
        _ => Err(UpdateFailure::Operand(
            "Type mismatch for attribute to update".to_string(),
        )),
    }
}

// ---------------------------------------------------------------------------
// Parser
// ---------------------------------------------------------------------------

fn parse_set_clause(
    stream: &mut TokenStream,
    actions: &mut Vec<SetAction>,
    too_deep: &mut bool,
) -> Result<(), String> {
    actions.push(parse_set_action(stream, too_deep)?);
    while matches!(stream.peek(), Some(Token::Comma)) {
        stream.next();
        actions.push(parse_set_action(stream, too_deep)?);
    }
    Ok(())
}

fn parse_set_action(stream: &mut TokenStream, too_deep: &mut bool) -> Result<SetAction, String> {
    let path = parse_raw_path(stream)?;
    stream.expect(&Token::Eq)?;
    let value = parse_set_value(stream, too_deep)?;
    Ok(SetAction { path, value })
}

/// How deeply the right-hand side of a SET action may nest. Each `(`, and
/// each `if_not_exists` or `list_append` written inside another, is one
/// level.
///
/// The value is read without one call per level, but what is built from it is
/// a tree that later steps walk and drop by calling themselves, so its depth
/// has to be bounded by something other than the length of the text.
///
/// This limit is Dynoxide's own; it and its message were not captured from
/// DynamoDB. DynamoDB documents a limit of 300 operators and functions in an
/// expression, which this parser doesn't apply to an UpdateExpression, and
/// 4,096 bytes hold about 240 nested calls, so nothing within DynamoDB's
/// documented limits nests deeper than this unless it is parentheses holding
/// nothing but more parentheses. A value past the limit used to run.
const MAX_SET_NESTING: usize = 300;

/// What the reader has open while it reads the next operand of a SET value.
enum OpenSet {
    /// A `(`, waiting for the value inside it and its `)`.
    Group,
    /// `if_not_exists(path,`, waiting for the operand it falls back to.
    IfNotExists(Vec<PathElement>),
    /// `list_append(`, waiting for its first operand.
    ListAppendFirst,
    /// `list_append(first,`, waiting for its second operand.
    ListAppendSecond(SetOperand),
    /// `left +`, waiting for the operand on its right.
    Plus(SetOperand),
    /// `left -`, waiting for the operand on its right.
    Minus(SetOperand),
}

/// What an operand starts with: something that nests another operand, or an
/// operand complete in itself.
enum SetOperandStart {
    Nests(OpenSet),
    Complete(SetOperand),
}

/// Read the right-hand side of a SET action: an operand, or two joined by `+`
/// or `-`, where an operand may be a parenthesised value or a function call
/// holding more operands.
///
/// What is open is kept in a list rather than in one call per level, so the
/// stack this uses doesn't grow with how deeply the text nests. Tokens are
/// taken in the order a recursive descent takes them, so a failure leaves the
/// stream on the same token. Text nested past [`MAX_SET_NESTING`] is still
/// read to its end, so that a syntax error anywhere in the expression is the
/// error reported, but nothing is built from it and `too_deep` is set.
fn parse_set_value(stream: &mut TokenStream, too_deep: &mut bool) -> Result<SetValue, String> {
    let mut open: Vec<OpenSet> = Vec::new();
    let mut nesting = 0usize;
    // Past the limit every operand stands in for what was written, so the
    // tree stays as shallow as the limit says.
    let built = |operand: SetOperand, too_deep: &bool| {
        if *too_deep {
            SetOperand::Path(Vec::new())
        } else {
            operand
        }
    };
    loop {
        let mut operand = loop {
            match start_set_operand(stream)? {
                SetOperandStart::Complete(operand) => break operand,
                SetOperandStart::Nests(opened) => {
                    nesting += 1;
                    if nesting > MAX_SET_NESTING {
                        *too_deep = true;
                    }
                    open.push(opened);
                }
            }
        };
        // Whether the operand is a sum in parentheses, which nothing more can
        // be added to or taken from.
        let mut grouped_sum = false;

        // Close everything the operand completes, innermost first, until
        // something asks for another operand.
        loop {
            // A complete value, when there is one: at the top it is the
            // result, and inside a `(` it becomes an operand again.
            let value = match open.pop() {
                Some(OpenSet::IfNotExists(path)) => {
                    stream.expect(&Token::RParen)?;
                    nesting -= 1;
                    operand = built(SetOperand::IfNotExists(path, Box::new(operand)), too_deep);
                    grouped_sum = false;
                    continue;
                }
                Some(OpenSet::ListAppendFirst) => {
                    // Check for correct number of operands
                    if !matches!(stream.peek(), Some(Token::Comma)) {
                        return Err(
                            "Invalid UpdateExpression: Incorrect number of operands for operator or function; \
                             operator or function: list_append, number of operands: 1".to_string()
                        );
                    }
                    stream.expect(&Token::Comma)?;
                    open.push(OpenSet::ListAppendSecond(operand));
                    break;
                }
                Some(OpenSet::ListAppendSecond(first)) => {
                    stream.expect(&Token::RParen)?;
                    nesting -= 1;
                    operand = built(
                        SetOperand::ListAppend(Box::new(first), Box::new(operand)),
                        too_deep,
                    );
                    grouped_sum = false;
                    continue;
                }
                Some(OpenSet::Plus(left)) => SetValue::Plus(left, operand),
                Some(OpenSet::Minus(left)) => SetValue::Minus(left, operand),
                enclosing @ (Some(OpenSet::Group) | None) => {
                    // The operand is the left-hand side of a value.
                    if enclosing.is_some() {
                        open.push(OpenSet::Group);
                    }
                    match stream.peek() {
                        // A sum in parentheses is a whole value: nothing more
                        // can be added to it or taken from it. `(a + :x) - :y`
                        // stops at the `-`, which the caller reports as the
                        // syntax error DynamoDB gives (captured eu-west-2,
                        // 2026-11-29).
                        _ if grouped_sum => SetValue::Operand(operand),
                        Some(Token::Plus) => {
                            stream.next();
                            open.push(OpenSet::Plus(operand));
                            break;
                        }
                        Some(Token::Minus) => {
                            stream.next();
                            open.push(OpenSet::Minus(operand));
                            break;
                        }
                        _ => SetValue::Operand(operand),
                    }
                }
            };
            match open.pop() {
                None => return Ok(value),
                Some(OpenSet::Group) => {
                    stream.expect(&Token::RParen)?;
                    nesting -= 1;
                    grouped_sum = matches!(value, SetValue::Plus(..) | SetValue::Minus(..));
                    operand = built(SetOperand::Group(Box::new(value)), too_deep);
                }
                // A sum is only ever opened at the top or directly inside a `(`.
                Some(_) => unreachable!("a SET value is closed by its `(` or by nothing"),
            }
        }
    }
}

/// Read the start of an operand, up to the point where it either is complete
/// or needs another operand read first.
fn start_set_operand(stream: &mut TokenStream) -> Result<SetOperandStart, String> {
    // Check for functions: if_not_exists, list_append
    if let Some(Token::Identifier(name)) = stream.peek() {
        let func_name = name.to_lowercase();
        let orig_name = name.clone();
        match func_name.as_str() {
            "if_not_exists" => {
                stream.next();
                stream.expect(&Token::LParen)?;

                // First argument must be a document path (not a value ref or function)
                match stream.peek() {
                    Some(Token::ValueRef(_)) => {
                        return Err(
                            "Invalid UpdateExpression: Operator or function requires a document path; \
                             operator or function: if_not_exists".to_string()
                        );
                    }
                    Some(Token::Identifier(fname))
                        if fname.to_lowercase() == "if_not_exists"
                            || fname.to_lowercase() == "list_append" =>
                    {
                        return Err(
                            "Invalid UpdateExpression: Operator or function requires a document path; \
                             operator or function: if_not_exists".to_string()
                        );
                    }
                    _ => {}
                }

                let path = parse_raw_path(stream)?;

                // Check for correct number of operands
                if !matches!(stream.peek(), Some(Token::Comma)) {
                    return Err(
                        "Invalid UpdateExpression: Incorrect number of operands for operator or function; \
                         operator or function: if_not_exists, number of operands: 1".to_string()
                    );
                }
                stream.expect(&Token::Comma)?;
                return Ok(SetOperandStart::Nests(OpenSet::IfNotExists(path)));
            }
            // Only as written: `LIST_APPEND`, or any other case, is an unknown
            // function name (UpdateItem in eu-west-2). `if_not_exists` in
            // another case is not captured and is still read as the function.
            "list_append" if orig_name == "list_append" => {
                stream.next();
                stream.expect(&Token::LParen)?;
                return Ok(SetOperandStart::Nests(OpenSet::ListAppendFirst));
            }
            _ => {
                // Check if this looks like a function call (identifier followed by '(')
                // If so, report "Invalid function name" for unknown functions.
                let saved_pos = stream.pos();
                stream.next();
                if matches!(stream.peek(), Some(Token::LParen)) {
                    return Err(format!(
                        "Invalid UpdateExpression: Invalid function name; function: {}",
                        orig_name
                    ));
                }
                // Rewind: not a function call, treat as path
                stream.set_pos(saved_pos);
            }
        }
    }

    match stream.peek() {
        // Parenthesised sub-expression, e.g. `(c - :v)`. The contents are a full
        // SET value (operand or arithmetic), evaluated on the same BigDecimal path.
        Some(Token::LParen) => {
            stream.next();
            Ok(SetOperandStart::Nests(OpenSet::Group))
        }
        Some(Token::ValueRef(_)) => {
            if let Some(Token::ValueRef(name)) = stream.next().cloned() {
                Ok(SetOperandStart::Complete(SetOperand::ValueRef(name)))
            } else {
                unreachable!()
            }
        }
        Some(Token::Identifier(_)) | Some(Token::NameRef(_)) => {
            let path = parse_raw_path(stream)?;
            Ok(SetOperandStart::Complete(SetOperand::Path(path)))
        }
        Some(t) => Err(format!("Expected operand in SET, got {t}")),
        None => Err("Expected operand in SET, got end of expression".to_string()),
    }
}

fn parse_remove_clause(
    stream: &mut TokenStream,
    actions: &mut Vec<Vec<PathElement>>,
) -> Result<(), String> {
    actions.push(parse_raw_path(stream)?);
    while matches!(stream.peek(), Some(Token::Comma)) {
        stream.next();
        actions.push(parse_raw_path(stream)?);
    }
    Ok(())
}

fn parse_add_clause(stream: &mut TokenStream, actions: &mut Vec<AddAction>) -> Result<(), String> {
    actions.push(parse_add_action(stream)?);
    while matches!(stream.peek(), Some(Token::Comma)) {
        stream.next();
        actions.push(parse_add_action(stream)?);
    }
    Ok(())
}

fn parse_add_action(stream: &mut TokenStream) -> Result<AddAction, String> {
    let path = parse_raw_path(stream)?;
    let value_ref = match stream.peek() {
        Some(Token::ValueRef(name)) => name.clone(),
        Some(t) => return Err(format!("Expected value reference in ADD, got {t}")),
        None => return Err("Expected value reference in ADD, got end of expression".to_string()),
    };
    stream.next();
    Ok(AddAction { path, value_ref })
}

fn parse_delete_clause(
    stream: &mut TokenStream,
    actions: &mut Vec<DeleteAction>,
) -> Result<(), String> {
    actions.push(parse_delete_action(stream)?);
    while matches!(stream.peek(), Some(Token::Comma)) {
        stream.next();
        actions.push(parse_delete_action(stream)?);
    }
    Ok(())
}

fn parse_delete_action(stream: &mut TokenStream) -> Result<DeleteAction, String> {
    let path = parse_raw_path(stream)?;
    let value_ref = match stream.peek() {
        Some(Token::ValueRef(name)) => name.clone(),
        Some(t) => return Err(format!("Expected value reference in DELETE, got {t}")),
        None => return Err("Expected value reference in DELETE, got end of expression".to_string()),
    };
    stream.next();
    Ok(DeleteAction { path, value_ref })
}

/// Format a BigDecimal number, stripping unnecessary trailing zeros.
/// DynamoDB returns numbers without scientific notation.
fn format_number(n: &bigdecimal::BigDecimal) -> String {
    let normalized = n.normalized();
    // Force scale >= 0 so BigDecimal renders without scientific notation.
    // When the exponent is negative (large integer like 1e38), with_scale(0)
    // expands to full decimal digits.
    if normalized.as_bigint_and_exponent().1 < 0 {
        normalized.with_scale(0).to_string()
    } else {
        normalized.to_string()
    }
}

#[cfg(test)]
mod charge_tests {
    use super::parse;
    use crate::expressions::TrackedExpressionAttributes;
    use crate::types::AttributeValue;
    use std::collections::HashMap;

    fn s(len: usize) -> AttributeValue {
        AttributeValue::S("x".repeat(len))
    }

    fn values() -> HashMap<String, AttributeValue> {
        let list = |items: Vec<AttributeValue>| AttributeValue::L(items);
        HashMap::from([
            (":v1".to_string(), s(1)),
            (":v10".to_string(), s(10)),
            (":s100".to_string(), s(100)),
            (":one".to_string(), AttributeValue::N("1".to_string())),
            (
                ":big".to_string(),
                AttributeValue::N("12345678901234567890".to_string()),
            ),
            (":lst".to_string(), list(vec![s(10)])),
            (":empty".to_string(), list(vec![])),
            (":b100".to_string(), AttributeValue::B(vec![7; 100])),
            (":true".to_string(), AttributeValue::BOOL(true)),
            (":null".to_string(), AttributeValue::NULL(true)),
            (
                ":ns".to_string(),
                AttributeValue::NS(vec!["1".to_string(), "22".to_string(), "333".to_string()]),
            ),
            (
                ":bs".to_string(),
                AttributeValue::BS(vec![vec![1; 100], vec![2; 50]]),
            ),
            (
                ":map".to_string(),
                AttributeValue::M(HashMap::from([("a".to_string(), s(100))])),
            ),
            (
                ":mixed".to_string(),
                list(vec![s(100), AttributeValue::N("5".to_string())]),
            ),
        ])
    }

    fn names() -> HashMap<String, String> {
        HashMap::from([
            ("#t".to_string(), "abcdefghij".to_string()),
            ("#b".to_string(), "b".to_string()),
            ("#e".to_string(), "\u{20ac}\u{20ac}".to_string()),
            ("#a".to_string(), "\u{e9}".to_string()),
            ("#m".to_string(), "\u{1f600}".to_string()),
        ])
    }

    /// The charge of one statement, resolving only the names and values it uses.
    fn charge(expr: &str) -> usize {
        let names = Some(names());
        let values = Some(values());
        let tracker = TrackedExpressionAttributes::without_tracking(&names, &values);
        parse(expr)
            .unwrap_or_else(|e| panic!("parse {expr:?}: {e}"))
            .request_charge(&tracker)
            .unwrap_or_else(|e| panic!("charge {expr:?}: {e}"))
    }

    /// The figure one statement is held to the limit by, from whichever
    /// measurement covers it.
    fn held(expr: &str) -> usize {
        let names = Some(names());
        let values = Some(values());
        let tracker = TrackedExpressionAttributes::without_tracking(&names, &values);
        parse(expr)
            .unwrap_or_else(|e| panic!("parse {expr:?}: {e}"))
            .size_held_to_limit(&tracker)
            .unwrap_or_else(|e| panic!("size {expr:?}: {e}"))
    }

    /// The six statements eu-west-2 was measured on again on 21 November
    /// 2026: each figure is the target attribute's name plus the value given,
    /// with none of the fixed costs below. The ceilings themselves are
    /// replayed against the engine in `tests/update_item_size_captures.rs`.
    #[test]
    fn a_statement_measured_on_21_november_counts_names_and_values() {
        let cases: &[(&str, usize)] = &[
            ("SET b = :v1", 1 + 1),
            ("SET l[0] = :v10", 1 + 10),
            ("SET c = if_not_exists(c, :s100)", 1 + 100),
            (
                "SET abcdefghij = if_not_exists(abcdefghij, :s100)",
                10 + 100,
            ),
            // An alias counts as the name it stands for.
            ("SET #t = if_not_exists(#t, :s100)", 10 + 100),
            // The path if_not_exists reads is free.
            ("SET c = if_not_exists(abcdefghij, :s100)", 1 + 100),
            // A value counts at every use, and the clauses add up.
            (
                "SET c = if_not_exists(c, :s100), d = if_not_exists(d, :s100)",
                2 * (1 + 100),
            ),
            (
                "SET c = if_not_exists(c, :s100), d = if_not_exists(d, :one)",
                (1 + 100) + (1 + 2),
            ),
            (
                "SET b = :v10, c = if_not_exists(c, :s100)",
                (1 + 10) + (1 + 100),
            ),
            // Not sent that day, and taken to be the same statement: the two
            // clauses the other way round, an alias for a plain target and
            // another list index.
            (
                "SET c = if_not_exists(c, :s100), b = :v10",
                (1 + 100) + (1 + 10),
            ),
            ("SET #e = :v10", 6 + 10),
            ("SET l[10] = :v10", 1 + 10),
        ];
        for (expr, expected) in cases {
            assert_eq!(held(expr), *expected, "{expr}");
        }
    }

    /// Any other statement keeps the whole 9 October charge, the statement's
    /// three and each clause's fixed cost included: that is still the newest
    /// measurement of it.
    #[test]
    fn any_other_statement_keeps_the_charge_captured_on_9_october() {
        let cases: &[(&str, usize)] = &[
            ("ADD n :one", 3 + 19 + 1 + 2),
            ("REMOVE r", 3 + 1 + 1),
            ("DELETE ss :v10", 3 + 1 + 2),
            // One such clause sends the whole statement there.
            ("SET b = :v1 REMOVE r", 3 + (19 + 1 + 1) + (1 + 1)),
            ("SET b = :v1 ADD n :one", 3 + (19 + 1 + 1) + (19 + 1 + 2)),
            ("SET b = :v1 DELETE ss :v10", 3 + (19 + 1 + 1) + (1 + 2)),
            (
                "SET b = :v1, n = n + :one",
                3 + (19 + 1 + 1) + (19 + 1 + 34 + 16 + 2),
            ),
            ("SET n = :v1 - :v10", 3 + 19 + 1 + 37 + 1 + 10),
            ("SET n = (n + :one)", 3 + 19 + 1 + 34 + 16 + 2),
            ("SET c = big", 3 + 19 + 1 + 18),
            ("SET l = list_append(l, :lst)", 3 + 19 + 1 + 37 + 16 + 14),
            // A target in a map, or more than one step deep.
            ("SET m.x = :v10", 3 + 19 + 6 + 10),
            ("SET m.#e = :v10", 3 + 19 + 11 + 10),
            ("SET m.a.x = :v10", 3 + 19 + 11 + 10),
            ("SET l[0].x = :v10", 3 + 19 + 11 + 10),
            // if_not_exists reading a nested path, or written through one.
            ("SET c = if_not_exists(m.z, :v1)", 3 + 19 + 1 + 39 + 31 + 1),
            (
                "SET m.x = if_not_exists(m.x, :v1)",
                3 + 19 + 6 + 39 + 31 + 1,
            ),
            // A combination of clauses that was not sent on 21 November, even
            // one made of clauses that were: two plain SETs, a list index
            // beside anything, three clauses.
            ("SET b = :v1, c = :v1", 3 + 2 * (19 + 1 + 1)),
            ("SET b = :v1, l[0] = :v10", 3 + (19 + 1 + 1) + (19 + 6 + 10)),
            (
                "SET l[0] = :v10, c = if_not_exists(c, :v1)",
                3 + (19 + 6 + 10) + (19 + 1 + 39 + 16 + 1),
            ),
            (
                "SET b = :v1, c = if_not_exists(c, :v1), d = if_not_exists(d, :v1)",
                3 + (19 + 1 + 1) + 2 * (19 + 1 + 39 + 16 + 1),
            ),
            // A value of a type that was not sent: only strings were, and a
            // number as the value if_not_exists is given.
            ("SET b = :one", 3 + 19 + 1 + 2),
            ("SET b = :true", 3 + 19 + 1 + 1),
            ("SET b = :map", 3 + 19 + 1 + 105),
            ("SET l[0] = :lst", 3 + 19 + 6 + 14),
            (
                "SET c = if_not_exists(c, :b100)",
                3 + 19 + 1 + 39 + 16 + 100,
            ),
            ("SET c = if_not_exists(c, :map)", 3 + 19 + 1 + 39 + 16 + 105),
            (
                "SET b = :v1, c = if_not_exists(c, :null)",
                3 + (19 + 1 + 1) + (19 + 1 + 39 + 16 + 1),
            ),
        ];
        for (expr, expected) in cases {
            assert_eq!(held(expr), *expected, "{expr}");
            assert_eq!(charge(expr), *expected, "{expr}");
        }
    }

    /// Every form the UpdateExpression grammar allows, at the cost eu-west-2
    /// charged for it on 9 October 2026. Each figure is the whole statement:
    /// three for the statement itself plus its clauses. The statements measured
    /// again on 21 November are no longer held to this figure; the tests above
    /// say which.
    #[test]
    fn each_form_is_charged_at_its_captured_cost() {
        let cases: &[(&str, usize)] = &[
            // Clauses, with a value operand.
            ("SET b = :v1", 3 + 19 + 1 + 1),
            ("SET #b = :v1", 3 + 19 + 1 + 1),
            ("SET b = :v1, c = :v1", 3 + 2 * (19 + 1 + 1)),
            ("ADD n :one", 3 + 19 + 1 + 2),
            ("ADD abcdefghij :one", 3 + 19 + 10 + 2),
            ("ADD m.n :one", 3 + 19 + 6 + 2),
            ("REMOVE r", 3 + 1 + 1),
            ("REMOVE abcdefghij", 3 + 1 + 10),
            ("DELETE ss :v10", 3 + 1 + 2),
            ("DELETE abcdefghij :v10", 3 + 1 + 10),
            ("DELETE m.ss :v10", 3 + 1 + 7),
            // Targets: the first element, then 4 plus each later element.
            ("SET l[0] = :v10", 3 + 19 + 6 + 10),
            ("SET l[10] = :v10", 3 + 19 + 7 + 10),
            ("SET m.a.x = :v10", 3 + 19 + 11 + 10),
            ("SET mmmmm.xxxxx = :v10", 3 + 19 + 14 + 10),
            ("SET l[0].x = :v10", 3 + 19 + 11 + 10),
            ("REMOVE l[1]", 3 + 1 + 6),
            ("REMOVE l[10]", 3 + 1 + 7),
            ("REMOVE m.y", 3 + 1 + 6),
            ("REMOVE m.a.y", 3 + 1 + 11),
            ("REMOVE abcdefghij[1]", 3 + 1 + 15),
            // A name counts its UTF-8 bytes.
            ("SET #e = :v10", 3 + 19 + 6 + 10),
            ("SET #a = :v10", 3 + 19 + 2 + 10),
            ("SET #m = :v10", 3 + 19 + 4 + 10),
            ("SET m.#e = :v10", 3 + 19 + 11 + 10),
            // Path operands: 1, then 14 plus each element; the value read is free.
            ("SET c = big", 3 + 19 + 1 + 18),
            ("SET c = abcdefghij", 3 + 19 + 1 + 25),
            ("SET c = #t", 3 + 19 + 1 + 25),
            ("SET c = #e", 3 + 19 + 1 + 21),
            ("SET c = m.z", 3 + 19 + 1 + 31),
            ("SET c = m.a.z", 3 + 19 + 1 + 46),
            ("SET c = l[0]", 3 + 19 + 1 + 31),
            ("SET c = l[10]", 3 + 19 + 1 + 32),
            // Arithmetic, and parentheses, which cost nothing.
            ("SET n = n + :one", 3 + 19 + 1 + 34 + 16 + 2),
            ("SET n = :one + n", 3 + 19 + 1 + 34 + 16 + 2),
            ("SET n = (n + :one)", 3 + 19 + 1 + 34 + 16 + 2),
            ("SET n = n + :big", 3 + 19 + 1 + 34 + 16 + 11),
            ("SET n = n + n", 3 + 19 + 1 + 34 + 16 + 16),
            ("SET n = :v1 + :v10", 3 + 19 + 1 + 34 + 1 + 10),
            ("SET n = n - :one", 3 + 19 + 1 + 37 + 16 + 2),
            ("SET n = :v1 - :v10", 3 + 19 + 1 + 37 + 1 + 10),
            ("SET #t = #t + :one", 3 + 19 + 10 + 34 + 25 + 2),
            // if_not_exists and list_append.
            ("SET c = if_not_exists(c, :v1)", 3 + 19 + 1 + 39 + 16 + 1),
            ("SET l = list_append(l, :lst)", 3 + 19 + 1 + 37 + 16 + 14),
            ("SET l = list_append(:lst, l)", 3 + 19 + 1 + 37 + 14 + 16),
            (
                "SET l = list_append(:empty, :lst)",
                3 + 19 + 1 + 37 + 3 + 14,
            ),
            (
                "SET l = list_append(if_not_exists(l, :empty), :lst)",
                3 + 19 + 1 + 37 + (39 + 16 + 3) + 14,
            ),
            // Every value type costs its size, at every use.
            (
                "SET c = if_not_exists(c, :s100)",
                3 + 19 + 1 + 39 + 16 + 100,
            ),
            (
                "SET c = if_not_exists(c, :b100)",
                3 + 19 + 1 + 39 + 16 + 100,
            ),
            ("SET c = if_not_exists(c, :true)", 3 + 19 + 1 + 39 + 16 + 1),
            ("SET c = if_not_exists(c, :null)", 3 + 19 + 1 + 39 + 16 + 1),
            ("SET c = if_not_exists(c, :ns)", 3 + 19 + 1 + 39 + 16 + 7),
            ("SET c = if_not_exists(c, :bs)", 3 + 19 + 1 + 39 + 16 + 150),
            ("SET c = if_not_exists(c, :map)", 3 + 19 + 1 + 39 + 16 + 105),
            (
                "SET c = if_not_exists(c, :mixed)",
                3 + 19 + 1 + 39 + 16 + 107,
            ),
            (
                "SET c = if_not_exists(c, :s100), d = if_not_exists(d, :s100)",
                3 + 2 * (19 + 1 + 39 + 16 + 100),
            ),
            // Clauses add up.
            (
                "SET c = :v10 ADD n :one REMOVE r DELETE ss :v1",
                3 + (19 + 1 + 10) + (19 + 1 + 2) + (1 + 1) + (1 + 2),
            ),
        ];
        let mut wrong = Vec::new();
        for (expr, expected) in cases {
            let got = charge(expr);
            if got != *expected {
                wrong.push(format!(
                    "{expr:?}: charged {got}, eu-west-2 charges {expected}"
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {} forms charged wrongly:\n{}",
            wrong.len(),
            cases.len(),
            wrong.join("\n")
        );
    }

    #[test]
    fn an_unresolved_name_or_value_is_an_error_rather_than_free() {
        let names = None;
        let values = None;
        let tracker = TrackedExpressionAttributes::without_tracking(&names, &values);
        assert!(
            parse("SET b = :v")
                .unwrap()
                .request_charge(&tracker)
                .is_err()
        );
        assert!(
            parse("SET #b = b")
                .unwrap()
                .request_charge(&tracker)
                .is_err()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One value of every type, for crossing with every stored type.
    fn every_type() -> Vec<AttributeValue> {
        vec![
            AttributeValue::S("x".into()),
            AttributeValue::N("1".into()),
            AttributeValue::B(vec![1]),
            AttributeValue::BOOL(true),
            AttributeValue::NULL(true),
            AttributeValue::L(vec![AttributeValue::N("1".into())]),
            AttributeValue::M(HashMap::new()),
            AttributeValue::SS(vec!["a".into()]),
            AttributeValue::NS(vec!["1".into()]),
            AttributeValue::BS(vec![vec![1]]),
        ]
    }

    /// The up-front type check and the applier read one table: whatever
    /// `add_fits` lets through, `apply_add` applies, and the other way round,
    /// for an absent attribute and for every stored type.
    #[test]
    fn the_add_type_check_agrees_with_the_applier() {
        let path = [PathElement::Attribute("a".into())];
        let mut stored = vec![None];
        stored.extend(every_type().into_iter().map(Some));
        for existing in &stored {
            for operand in every_type() {
                let mut item = HashMap::new();
                if let Some(value) = existing {
                    item.insert("a".to_string(), value.clone());
                }
                assert_eq!(
                    add_fits(existing.as_ref(), &operand),
                    apply_add(&mut item, &path, &operand).is_ok(),
                    "ADD {operand:?} to {existing:?}"
                );
            }
        }
    }

    /// A path failure keeps its own message whatever the wording, and an operand
    /// failure is the data-type error whatever the wording.
    #[test]
    fn an_add_or_delete_failure_is_told_by_its_kind_not_its_text() {
        let mut item = HashMap::new();
        item.insert("s".to_string(), AttributeValue::S("x".into()));
        let number = AttributeValue::N("1".into());
        let top_level_index = [PathElement::Index(0)];
        let failure = apply_add(&mut item, &top_level_index, &number).unwrap_err();
        assert_eq!(
            operand_or_path_error(failure),
            "Cannot index into top-level item"
        );
        let failure = apply_delete(&mut item, &top_level_index, &number).unwrap_err();
        assert_eq!(
            operand_or_path_error(failure),
            "Cannot index into top-level item"
        );
        let on_a_string = [PathElement::Attribute("s".into())];
        let failure = apply_add(&mut item, &on_a_string, &number).unwrap_err();
        assert_eq!(operand_or_path_error(failure), OPERAND_TYPE);
    }

    #[test]
    fn the_delete_type_check_agrees_with_the_applier() {
        let path = [PathElement::Attribute("a".into())];
        let mut stored = vec![None];
        stored.extend(every_type().into_iter().map(Some));
        for existing in &stored {
            for operand in every_type() {
                let mut item = HashMap::new();
                if let Some(value) = existing {
                    item.insert("a".to_string(), value.clone());
                }
                assert_eq!(
                    delete_fits(existing.as_ref(), &operand),
                    apply_delete(&mut item, &path, &operand).is_ok(),
                    "DELETE {operand:?} from {existing:?}"
                );
            }
        }
    }

    fn make_item(pairs: &[(&str, AttributeValue)]) -> HashMap<String, AttributeValue> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn vals(pairs: &[(&str, AttributeValue)]) -> Option<HashMap<String, AttributeValue>> {
        Some(make_item(pairs))
    }

    fn make_tracker<'a>(
        names: &'a Option<HashMap<String, String>>,
        values: &'a Option<HashMap<String, AttributeValue>>,
    ) -> TrackedExpressionAttributes<'a> {
        TrackedExpressionAttributes::new(names, values)
    }

    #[test]
    fn test_set_simple() {
        let expr = parse("SET label = :val").unwrap();
        assert_eq!(expr.set_actions.len(), 1);
        assert!(expr.remove_actions.is_empty());
    }

    #[test]
    fn test_set_multiple() {
        let expr = parse("SET a = :v1, b = :v2").unwrap();
        assert_eq!(expr.set_actions.len(), 2);
    }

    #[test]
    fn test_set_arithmetic_plus() {
        let expr = parse("SET tally = tally + :inc").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            ("tally", AttributeValue::N("10".into())),
        ]);
        let av = vals(&[(":inc", AttributeValue::N("5".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["tally"], AttributeValue::N("15".into()));
    }

    #[test]
    fn test_set_arithmetic_minus() {
        let expr = parse("SET price = price - :discount").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            ("price", AttributeValue::N("100".into())),
        ]);
        let av = vals(&[(":discount", AttributeValue::N("25".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["price"], AttributeValue::N("75".into()));
    }

    #[test]
    fn test_set_if_not_exists() {
        let expr = parse("SET hits = if_not_exists(hits, :zero)").unwrap();
        let mut item = make_item(&[("pk", AttributeValue::S("k".into()))]);
        let av = vals(&[(":zero", AttributeValue::N("0".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["hits"], AttributeValue::N("0".into()));

        // Apply again: existing value should be preserved
        let tracker2 = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker2).unwrap();
        assert_eq!(item["hits"], AttributeValue::N("0".into()));
    }

    #[test]
    fn test_set_list_append() {
        let expr = parse("SET entries = list_append(entries, :new)").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            (
                "entries",
                AttributeValue::L(vec![AttributeValue::S("a".into())]),
            ),
        ]);
        let av = vals(&[(
            ":new",
            AttributeValue::L(vec![AttributeValue::S("b".into())]),
        )]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        if let AttributeValue::L(list) = &item["entries"] {
            assert_eq!(list.len(), 2);
        } else {
            panic!("Expected list");
        }
    }

    #[test]
    fn test_remove() {
        let expr = parse("REMOVE attr1, attr2").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            ("attr1", AttributeValue::S("a".into())),
            ("attr2", AttributeValue::S("b".into())),
            ("attr3", AttributeValue::S("c".into())),
        ]);
        let no_names = None;
        let no_values = None;
        let tracker = make_tracker(&no_names, &no_values);
        apply(&mut item, &expr, &tracker).unwrap();
        assert!(!item.contains_key("attr1"));
        assert!(!item.contains_key("attr2"));
        assert!(item.contains_key("attr3"));
    }

    #[test]
    fn test_add_number() {
        let expr = parse("ADD tally :inc").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            ("tally", AttributeValue::N("10".into())),
        ]);
        let av = vals(&[(":inc", AttributeValue::N("5".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["tally"], AttributeValue::N("15".into()));
    }

    #[test]
    fn test_add_number_create() {
        let expr = parse("ADD tally :val").unwrap();
        let mut item = make_item(&[("pk", AttributeValue::S("k".into()))]);
        let av = vals(&[(":val", AttributeValue::N("1".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["tally"], AttributeValue::N("1".into()));
    }

    #[test]
    fn test_add_string_set() {
        let expr = parse("ADD colors :new_colors").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            (
                "colors",
                AttributeValue::SS(vec!["red".into(), "blue".into()]),
            ),
        ]);
        let av = vals(&[(
            ":new_colors",
            AttributeValue::SS(vec!["blue".into(), "green".into()]),
        )]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        if let AttributeValue::SS(set) = &item["colors"] {
            assert_eq!(set.len(), 3); // red, blue, green (blue deduplicated)
            assert!(set.contains(&"green".to_string()));
        } else {
            panic!("Expected SS");
        }
    }

    #[test]
    fn test_delete_string_set() {
        let expr = parse("DELETE colors :remove").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            (
                "colors",
                AttributeValue::SS(vec!["red".into(), "blue".into(), "green".into()]),
            ),
        ]);
        let av = vals(&[(
            ":remove",
            AttributeValue::SS(vec!["blue".into(), "green".into()]),
        )]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        if let AttributeValue::SS(set) = &item["colors"] {
            assert_eq!(set, &vec!["red".to_string()]);
        } else {
            panic!("Expected SS");
        }
    }

    #[test]
    fn test_combined_set_remove() {
        let expr = parse("SET label = :name REMOVE old_attr").unwrap();
        assert_eq!(expr.set_actions.len(), 1);
        assert_eq!(expr.remove_actions.len(), 1);
    }

    #[test]
    fn test_duplicate_clause_error() {
        let result = parse("SET a = :v SET b = :w");
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("only be used once"));
    }

    /// #35(a): a later SET reads the pre-update value of an earlier target.
    #[test]
    fn test_set_reads_pre_update_snapshot() {
        let expr = parse("SET a = :v, b = a").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            ("a", AttributeValue::S("OLD".into())),
        ]);
        let av = vals(&[(":v", AttributeValue::S("NEW".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["a"], AttributeValue::S("NEW".into()));
        assert_eq!(item["b"], AttributeValue::S("OLD".into()));
    }

    /// #35(b): a parenthesised arithmetic group parses and evaluates.
    #[test]
    fn test_set_parenthesised_arithmetic() {
        let expr = parse("SET c = (c - :v)").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            ("c", AttributeValue::N("10".into())),
        ]);
        let av = vals(&[(":v", AttributeValue::N("3".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["c"], AttributeValue::N("7".into()));
    }

    /// #35(b): high-precision arithmetic inside a group stays exact (BigDecimal path).
    #[test]
    fn test_set_parenthesised_arithmetic_bigdecimal() {
        let expr = parse("SET c = (c + :v)").unwrap();
        let mut item = make_item(&[
            ("pk", AttributeValue::S("k".into())),
            ("c", AttributeValue::N("100000000000000000000".into())),
        ]);
        let av = vals(&[(":v", AttributeValue::N("1".into()))]);
        let no_names = None;
        let tracker = make_tracker(&no_names, &av);
        apply(&mut item, &expr, &tracker).unwrap();
        assert_eq!(item["c"], AttributeValue::N("100000000000000000001".into()));
    }

    #[test]
    fn update_expression_syntax_error_includes_quoted_token_and_near_window() {
        // The conformance suite pins the AWS string for "INVALID SYNTAX HERE":
        //   Invalid UpdateExpression: Syntax error; token: "INVALID", near: "INVALID SYNTAX"
        let err = parse("INVALID SYNTAX HERE").unwrap_err();
        assert_eq!(
            err,
            r#"Invalid UpdateExpression: Syntax error; token: "INVALID", near: "INVALID SYNTAX""#
        );
    }
}
