package file

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	bq "cloud.google.com/go/bigquery"
	googlesql "github.com/goccy/go-googlesql"
	"github.com/kitagry/bqls/langserver/internal/bigquery"
	"github.com/kitagry/bqls/langserver/internal/lsp"
	"github.com/kitagry/bqls/langserver/internal/source/bqparser"
	"github.com/sirupsen/logrus"
)

type Analyzer struct {
	logger   *logrus.Logger
	bqClient bigquery.Client
	catalog  *Catalog
}

func NewAnalyzer(logger *logrus.Logger, bqClient bigquery.Client) *Analyzer {
	catalog := NewCatalog(bqClient)

	return &Analyzer{
		logger:   logger,
		bqClient: bqClient,
		catalog:  catalog,
	}
}

// unsupportedPipeFeatures are GoogleSQL pipe features that are not listed in
// BigQuery's pipe syntax reference, so queries using them must be reported as errors.
// https://cloud.google.com/bigquery/docs/reference/standard-sql/pipe-syntax
var unsupportedPipeFeatures = []googlesql.LanguageFeature{
	googlesql.LanguageFeatureFeaturePipeStaticDescribe,
	googlesql.LanguageFeatureFeaturePipeAssert,
	googlesql.LanguageFeatureFeaturePipeLog,
	googlesql.LanguageFeatureFeaturePipeIf,
	googlesql.LanguageFeatureFeaturePipeFork,
	googlesql.LanguageFeatureFeaturePipeTee,
	googlesql.LanguageFeatureFeaturePipeExportData,
	googlesql.LanguageFeatureFeaturePipeCreateTable,
	googlesql.LanguageFeatureFeaturePipeInsert,
	googlesql.LanguageFeatureFeaturePipeRecursiveUnion,
	googlesql.LanguageFeatureFeaturePipeDescribe,
	googlesql.LanguageFeatureFeaturePipeCallInputTable,
	googlesql.LanguageFeatureFeaturePipeAggregateWithDifferentialPrivacy,
}

// unsupportedFeatures are non-pipe GoogleSQL features that BigQuery's GoogleSQL
// reference does not include, so queries using them must be reported as errors.
// https://cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax
var unsupportedFeatures = []googlesql.LanguageFeature{
	// https://cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax
	googlesql.LanguageFeatureFeatureLateralJoin,
	googlesql.LanguageFeatureFeatureForUpdate,
	googlesql.LanguageFeatureFeatureWithRecursiveDepthModifier,
	googlesql.LanguageFeatureFeatureOrderByCollate,
	googlesql.LanguageFeatureFeatureStratifiedReservoirTablesample,
	googlesql.LanguageFeatureFeatureMultiwayUnnest,
	googlesql.LanguageFeatureFeatureUnnestAndFlattenArrays,
	googlesql.LanguageFeatureFeatureMultiGroupingSets,
	// https://cloud.google.com/bigquery/docs/table-sampling#limitations
	googlesql.LanguageFeatureFeatureTablesampleFromTableValuedFunctions,

	// https://cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax
	googlesql.LanguageFeatureFeatureDmlReturning,
	googlesql.LanguageFeatureFeatureInsertOnConflictClause,
	googlesql.LanguageFeatureFeatureArrayElementsWithSet,
	googlesql.LanguageFeatureFeatureJsonSubfieldsWithSet,
	googlesql.LanguageFeatureFeatureNestedUpdateDeleteWithOffset,
	googlesql.LanguageFeatureFeatureCorrelatedRefsInNestedDml,

	// https://cloud.google.com/bigquery/docs/reference/standard-sql/array_functions
	googlesql.LanguageFeatureFeatureInlineLambdaArgument,
	googlesql.LanguageFeatureFeatureSafeFunctionCallWithLambdaArgs,
	// https://cloud.google.com/bigquery/docs/reference/standard-sql/data-definition-language#create_function_statement
	googlesql.LanguageFeatureFeatureFunctionArgumentsWithDefaults,
	// https://cloud.google.com/bigquery/docs/reference/standard-sql/collation-concepts#limitations
	googlesql.LanguageFeatureFeatureTypeAnnotationsOnSqlFunctionArguments,

	// https://cloud.google.com/bigquery/docs/reference/standard-sql/data-types
	googlesql.LanguageFeatureFeatureUuidType,
	googlesql.LanguageFeatureFeatureTokenizedSearch,
	googlesql.LanguageFeatureFeatureArrayEquality,
	googlesql.LanguageFeatureFeatureArrayOrdering,
	googlesql.LanguageFeatureFeatureJsonTypeComparison,
	googlesql.LanguageFeatureFeatureGroupByGraphPath,

	// BigQuery has no PROTO type.
	googlesql.LanguageFeatureFeatureReplaceFields,
	googlesql.LanguageFeatureFeatureReplaceFieldsAllowMultiOneof,
	googlesql.LanguageFeatureFeatureFilterFields,
	googlesql.LanguageFeatureFeatureBracedProtoConstructors,
	googlesql.LanguageFeatureFeatureExtractFromProto,
	googlesql.LanguageFeatureFeatureExtractOneofCase,
	googlesql.LanguageFeatureFeatureProtoMaps,
	googlesql.LanguageFeatureFeatureProtoExtensionsWithNew,
	googlesql.LanguageFeatureFeatureProtoExtensionsWithSet,
	googlesql.LanguageFeatureFeatureProtoDefaultIfNull,
	googlesql.LanguageFeatureFeatureEnumValueDescriptorProto,
	googlesql.LanguageFeatureFeatureFromAndToProtoInterval,
	googlesql.LanguageFeatureFeatureIgnoreProto3UseDefaults,

	// https://cloud.google.com/bigquery/docs/reference/standard-sql/data-definition-language
	googlesql.LanguageFeatureFeatureCheckConstraint,
	// The legacy syntax makes GRANT TO mandatory in CREATE ROW ACCESS POLICY, but it is optional in BigQuery.
	googlesql.LanguageFeatureFeatureAllowLegacyRowAccessPolicySyntax,
	googlesql.LanguageFeatureFeatureExperimentalModules,

	// https://cloud.google.com/bigquery/docs/reference/standard-sql/graph-patterns
	googlesql.LanguageFeatureFeatureSqlGraphPathSearchPrefixPathCount,
	// https://cloud.google.com/bigquery/docs/reference/standard-sql/graph-query-statements
	googlesql.LanguageFeatureFeatureSqlGraphSetOperationPropagationMode,
	// https://cloud.google.com/bigquery/docs/reference/standard-sql/graph-schema-statements
	googlesql.LanguageFeatureFeatureSqlGraphDynamicLabelPropertiesInDdl,
	googlesql.LanguageFeatureFeatureSqlGraphDynamicLabelExtensionInDdl,
	googlesql.LanguageFeatureFeatureSqlGraphDynamicElementType,
}

func newLanguageOptions() (*googlesql.LanguageOptions, error) {
	langOpt, err := googlesql.NewLanguageOptions()
	if err != nil {
		return nil, err
	}
	if err := langOpt.SetNameResolutionMode(googlesql.NameResolutionModeNameResolutionDefault); err != nil {
		return nil, err
	}
	if err := langOpt.SetProductMode(googlesql.ProductModeProductExternal); err != nil {
		return nil, err
	}
	if err := langOpt.EnableMaximumLanguageFeatures(); err != nil {
		return nil, err
	}
	for _, f := range slices.Concat(unsupportedPipeFeatures, unsupportedFeatures) {
		if err := langOpt.DisableLanguageFeature(f); err != nil {
			return nil, err
		}
	}
	if err := langOpt.EnableLanguageFeature(googlesql.LanguageFeatureFeatureV13AllowDashesInTableName); err != nil {
		return nil, err
	}
	if err := langOpt.EnableLanguageFeature(googlesql.LanguageFeatureFeatureV13Qualify); err != nil {
		return nil, err
	}
	if err := langOpt.EnableLanguageFeature(googlesql.LanguageFeatureFeatureV13ScriptLabel); err != nil {
		return nil, err
	}
	if err := langOpt.EnableLanguageFeature(googlesql.LanguageFeatureFeatureAnalyticFunctions); err != nil {
		return nil, err
	}
	// GoogleSQL marks this feature as in development, so EnableMaximumLanguageFeatures
	// leaves it off even though BigQuery supports LIKE ANY|SOME|ALL UNNEST(array).
	// https://cloud.google.com/bigquery/docs/reference/standard-sql/operators#like_operator_quantified
	if err := langOpt.EnableLanguageFeature(googlesql.LanguageFeatureFeatureLikeAnySomeAllArray); err != nil {
		return nil, err
	}
	if err := langOpt.SetSupportsAllStatementKinds(); err != nil {
		return nil, err
	}
	if err := langOpt.EnableAllReservableKeywords(true); err != nil {
		return nil, err
	}
	if err := langOpt.EnableReservableKeyword("QUALIFY", true); err != nil {
		return nil, err
	}
	return langOpt, nil
}

func (a *Analyzer) newAnalyzerOptions(langOpt *googlesql.LanguageOptions, tf *googlesql.TypeFactory) (*googlesql.AnalyzerOptions, error) {
	opts, err := googlesql.NewAnalyzerOptions2()
	if err != nil {
		return nil, err
	}
	if err := opts.SetLanguage(langOpt); err != nil {
		return nil, err
	}
	if err := opts.SetAllowUndeclaredParameters(true); err != nil {
		return nil, err
	}
	if err := opts.SetErrorMessageMode(googlesql.ErrorMessageModeErrorMessageOneLine); err != nil {
		return nil, err
	}
	if err := opts.SetParseLocationRecordType(googlesql.ParseLocationRecordTypeParseLocationRecordCodeSearch); err != nil {
		return nil, err
	}
	if err := addBigQuerySystemVariables(opts, tf); err != nil {
		return nil, err
	}
	return opts, nil
}

func (a *Analyzer) AnalyzeStatement(rawText string, stmt googlesql.ASTStatementNode, catalog *Catalog) (*googlesql.AnalyzerOutput, error) {
	params, err := collectConstrainedParameters(stmt)
	if err != nil {
		return nil, err
	}
	scope := a.scopeCatalog(rawText, stmt, catalog)
	if alter, ok := stmt.(*googlesql.ASTAlterRowAccessPolicyStatement); ok {
		scope = a.withRowAccessPolicyTarget(alter, scope, catalog)
	}
	analyze := func(likePatternType func() (googlesql.Googlesql_TypeNode, error)) (*googlesql.AnalyzerOutput, error) {
		opts, err := a.newAnalyzerOptions(catalog.langOpts, catalog.TypeFactory())
		if err != nil {
			return nil, err
		}
		if err := params.declare(opts, catalog.TypeFactory(), likePatternType); err != nil {
			return nil, err
		}
		return analyzeWithTemplatedFunctions(a, catalog, func() (*googlesql.AnalyzerOutput, error) {
			return googlesql.AnalyzeStatementFromParserAST(stmt, opts, rawText, scope, catalog.TypeFactory())
		})
	}
	if len(params.likePatterns) == 0 {
		return analyze(nil)
	}
	// LIKE accepts only STRING or BYTES, so one of the two element types is
	// the left-hand side's type. Report the STRING attempt's error when both
	// fail, because the left-hand side is then neither or the error is
	// unrelated to the parameter.
	out, err := analyze(catalog.TypeFactory().GetString)
	if err == nil {
		return out, nil
	}
	if bytesOut, bytesErr := analyze(catalog.TypeFactory().GetBytes); bytesErr == nil {
		return bytesOut, nil
	}
	return out, err
}

// constrainedParameters are named query parameters whose type GoogleSQL
// cannot infer from where they appear. GoogleSQL defaults unconstrained
// parameters to INT64 and checks these positions before inferring their
// required type, so they are declared up front without changing SQL or
// suppressing errors for literals and other expressions.
type constrainedParameters struct {
	// snapshots appear as the FOR SYSTEM_TIME AS OF expression, which must
	// be a TIMESTAMP.
	snapshots []string
	// likePatterns appear as LIKE ANY|SOME|ALL UNNEST(@p), which must be an
	// array of the left-hand side's type. GoogleSQL infers this for
	// IN UNNEST(@p) but not for LIKE.
	likePatterns []string
}

func collectConstrainedParameters(stmt googlesql.ASTStatementNode) (constrainedParameters, error) {
	var params constrainedParameters
	seen := make(map[string]bool)
	add := func(dst *[]string, expr googlesql.ASTExpressionNode) error {
		name, ok, err := namedParameter(expr)
		if err != nil || !ok || seen[name] {
			return err
		}
		seen[name] = true
		*dst = append(*dst, name)
		return nil
	}
	err := Walk(stmt, func(node googlesql.ASTNode) error {
		switch n := node.(type) {
		case *googlesql.ASTForSystemTime:
			expr, err := n.Expression()
			if err != nil {
				return err
			}
			return add(&params.snapshots, expr)
		case *googlesql.ASTLikeExpression:
			unnest, err := n.UnnestExpr()
			if err != nil || unnest == nil {
				return err
			}
			expr, err := unnest.Expression()
			if err != nil {
				return err
			}
			return add(&params.likePatterns, expr)
		}
		return nil
	})
	return params, err
}

func (p constrainedParameters) declare(opts *googlesql.AnalyzerOptions, tf *googlesql.TypeFactory, likePatternType func() (googlesql.Googlesql_TypeNode, error)) error {
	for _, name := range p.snapshots {
		timestamp, err := tf.GetTimestamp()
		if err != nil {
			return err
		}
		if err := opts.AddQueryParameter(name, timestamp); err != nil {
			return err
		}
	}
	for _, name := range p.likePatterns {
		elem, err := likePatternType()
		if err != nil {
			return err
		}
		array, err := tf.MakeArrayType2(elem)
		if err != nil {
			return err
		}
		if err := opts.AddQueryParameter(name, array); err != nil {
			return err
		}
	}
	return nil
}

// namedParameter returns the normalized name when expr is a bare named
// parameter.
func namedParameter(expr googlesql.ASTExpressionNode) (string, bool, error) {
	parameter, ok := expr.(*googlesql.ASTParameterExpr)
	if !ok {
		return "", false, nil
	}
	identifier, err := parameter.Name()
	if err != nil || identifier == nil {
		return "", false, err
	}
	name, err := identifier.GetAsString()
	if err != nil {
		return "", false, err
	}
	// Match GoogleSQL's ASCII-only parameter name normalization. Quoted
	// non-ASCII names differing in case remain distinct parameters.
	return strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, name), true, nil
}

// withRowAccessPolicyTarget returns scope unchanged when the target cannot be
// layered, so that the analyzer reports the statement's own errors.
func (a *Analyzer) withRowAccessPolicyTarget(stmt *googlesql.ASTAlterRowAccessPolicyStatement, scope googlesql.CatalogNode, catalog *Catalog) googlesql.CatalogNode {
	pe, err := stmt.Path()
	if err != nil || pe == nil {
		return scope
	}
	namePath, err := pe.ToIdentifierVector()
	if err != nil || len(namePath) == 0 {
		return scope
	}
	layered, err := catalog.withRowAccessPolicyTarget(namePath, scope)
	if err != nil {
		a.logger.Debugf("failed to layer the target table of ALTER ROW ACCESS POLICY: %v", err)
		return scope
	}
	return layered
}

// analyzeScriptStatement analyzes the expressions and the query of a script
// control statement or a SET statement, which the resolver cannot analyze as
// a statement. The statements in its body are analyzed on their own.
func (a *Analyzer) analyzeScriptStatement(rawText string, stmt googlesql.ASTStatementNode, catalog *Catalog) error {
	exprs, err := scriptStatementExpressions(stmt)
	if err != nil {
		return err
	}
	var query googlesql.ASTNode
	if loop, ok := stmt.(*googlesql.ASTForInStatement); ok {
		q, err := loop.Query()
		if err != nil {
			return err
		}
		if q != nil {
			query = q
		}
	}
	if len(exprs) == 0 && query == nil {
		return nil
	}

	opts, err := a.newAnalyzerOptions(catalog.langOpts, catalog.TypeFactory())
	if err != nil {
		return err
	}
	// The scope of stmt excludes the names stmt itself brings into scope, so a
	// FOR...IN query cannot refer to its own loop variable.
	scope := a.scopeCatalog(rawText, stmt, catalog)
	for _, e := range exprs {
		masked, ok := maskOutsideNode(rawText, e.expr)
		if !ok {
			continue
		}
		out, err := analyzeWithTemplatedFunctions(a, catalog, func() (*googlesql.AnalyzerOutput, error) {
			return googlesql.AnalyzeExpression(masked, opts, scope, catalog.TypeFactory())
		})
		if err != nil {
			return err
		}
		if !e.condition {
			continue
		}
		coercible, err := isCoercibleToBool(out)
		if err != nil {
			return err
		}
		if !coercible {
			loc, _ := e.expr.GetParseLocationRange()
			start, end := parseLocStart(loc), parseLocEnd(loc)
			return fmt.Errorf("Cannot coerce expression %s to type BOOL %s", rawText[start:end], zetaSQLLocation(rawText, start))
		}
	}
	if caseStmt, ok := stmt.(*googlesql.ASTCaseStatement); ok {
		if err := a.checkCaseStatementValues(rawText, caseStmt, exprs, opts, scope, catalog); err != nil {
			return err
		}
	}
	if query != nil {
		masked, ok := maskOutsideNode(rawText, query)
		if !ok {
			return nil
		}
		if _, err := analyzeWithTemplatedFunctions(a, catalog, func() (*googlesql.AnalyzerOutput, error) {
			return googlesql.AnalyzeStatement(masked, opts, scope, catalog.TypeFactory())
		}); err != nil {
			return err
		}
	}
	return nil
}

// isCoercibleToBool reports whether the analyzed expression can be used where
// BigQuery requires BOOL: a BOOL expression or an untyped NULL.
func isCoercibleToBool(out *googlesql.AnalyzerOutput) (bool, error) {
	expr, err := out.ResolvedExpr()
	if err != nil || expr == nil {
		return true, err
	}
	typ, err := expr.Type()
	if err != nil || typ == nil {
		return true, err
	}
	isBool, err := typ.IsBool()
	if err != nil || isBool {
		return true, err
	}
	literal, ok := expr.(*googlesql.ResolvedLiteral)
	if !ok {
		return false, nil
	}
	explicit, err := literal.HasExplicitType()
	if err != nil || explicit {
		return false, err
	}
	value, err := literal.Value()
	if err != nil || value == nil {
		return false, err
	}
	return value.IsNull()
}

// checkCaseStatementValues reports an error if the WHEN values of a CASE
// statement with an operand cannot be compared with it. exprs are the
// expressions of stmt, which have already been analyzed on their own.
func (a *Analyzer) checkCaseStatementValues(rawText string, stmt *googlesql.ASTCaseStatement, exprs []scriptExpression, opts *googlesql.AnalyzerOptions, scope googlesql.CatalogNode, catalog *Catalog) error {
	operand, err := stmt.Expression()
	if err != nil || operand == nil || len(exprs) < 2 {
		return err
	}
	// Let GoogleSQL find a common supertype by resolving the equivalent CASE
	// expression. Each operand is followed by a line break so that a trailing
	// line comment cannot swallow the parenthesis.
	var b strings.Builder
	for i, e := range exprs {
		loc, err := e.expr.GetParseLocationRange()
		if err != nil {
			return err
		}
		start, end := parseLocStart(loc), parseLocEnd(loc)
		if start < 0 || end < start || end > len(rawText) {
			return nil
		}
		text := rawText[start:end]
		if i == 0 {
			fmt.Fprintf(&b, "CASE (%s\n)", text)
			continue
		}
		fmt.Fprintf(&b, " WHEN (%s\n) THEN NULL", text)
	}
	b.WriteString(" END")
	if _, err := analyzeWithTemplatedFunctions(a, catalog, func() (*googlesql.AnalyzerOutput, error) {
		return googlesql.AnalyzeExpression(b.String(), opts, scope, catalog.TypeFactory())
	}); err != nil {
		loc, _ := stmt.GetParseLocationRange()
		return fmt.Errorf("CASE...WHEN statement values have incompatible types %s", zetaSQLLocation(rawText, parseLocStart(loc)))
	}
	return nil
}

// scriptExpression is an expression that a script statement evaluates.
type scriptExpression struct {
	expr googlesql.ASTExpressionNode
	// condition reports whether BigQuery requires expr to be BOOL.
	condition bool
}

// scriptStatementExpressions returns the expressions that stmt itself
// evaluates, in source order, excluding those in the statements of its body.
func scriptStatementExpressions(stmt googlesql.ASTStatementNode) ([]scriptExpression, error) {
	var exprs []scriptExpression
	adder := func(condition bool) func(googlesql.ASTExpressionNode, error) error {
		return func(expr googlesql.ASTExpressionNode, err error) error {
			if err != nil {
				return err
			}
			if expr != nil {
				exprs = append(exprs, scriptExpression{expr: expr, condition: condition})
			}
			return nil
		}
	}
	add, addCondition := adder(false), adder(true)
	switch n := stmt.(type) {
	case *googlesql.ASTSingleAssignment:
		return exprs, add(n.Expression())
	case *googlesql.ASTAssignmentFromStruct:
		return exprs, add(n.StructExpression())
	case *googlesql.ASTParameterAssignment:
		return exprs, add(n.Expression())
	case *googlesql.ASTIfStatement:
		if err := addCondition(n.Condition()); err != nil {
			return nil, err
		}
		clauses, err := n.ElseifClauses()
		if err != nil || clauses == nil {
			return exprs, err
		}
		num, err := clauses.NumChildren()
		if err != nil {
			return nil, err
		}
		for i := int32(0); i < num; i++ {
			clause, err := clauses.ElseifClauses(i)
			if err != nil {
				return nil, err
			}
			if err := addCondition(clause.Condition()); err != nil {
				return nil, err
			}
		}
		return exprs, nil
	case *googlesql.ASTWhileStatement:
		// WHILE without a condition is LOOP.
		return exprs, addCondition(n.Condition())
	case *googlesql.ASTRepeatStatement:
		until, err := n.UntilClause()
		if err != nil || until == nil {
			return exprs, err
		}
		return exprs, addCondition(until.Condition())
	case *googlesql.ASTCaseStatement:
		operand, err := n.Expression()
		if err := add(operand, err); err != nil {
			return nil, err
		}
		// Without an operand, CASE...WHEN takes conditions like IF.
		addWhen := addCondition
		if operand != nil {
			addWhen = add
		}
		clauses, err := n.WhenThenClauses()
		if err != nil || clauses == nil {
			return exprs, err
		}
		num, err := clauses.NumChildren()
		if err != nil {
			return nil, err
		}
		for i := int32(0); i < num; i++ {
			clause, err := clauses.WhenThenClauses(i)
			if err != nil {
				return nil, err
			}
			if err := addWhen(clause.Condition()); err != nil {
				return nil, err
			}
		}
		return exprs, nil
	case *googlesql.ASTRaiseStatement:
		return exprs, add(n.Message())
	}
	return nil, nil
}

// maskOutsideNode masks rawText outside node, reporting false if node's
// location does not lie within rawText.
func maskOutsideNode(rawText string, node googlesql.ASTNode) (string, bool) {
	loc, err := node.GetParseLocationRange()
	if err != nil {
		return "", false
	}
	start, end := parseLocStart(loc), parseLocEnd(loc)
	if start < 0 || end < start || end > len(rawText) {
		return "", false
	}
	return maskOutside(rawText, start, end), true
}

// maskOutside blanks everything except rawText[start:end]. Each character
// becomes one space and line breaks and tabs are kept, so the masked text has
// the same code-point/tab column layout as rawText in GoogleSQL's eyes and
// reported columns can be converted to byte offsets against rawText.
func maskOutside(rawText string, start, end int) string {
	var b strings.Builder
	b.Grow(len(rawText))
	for i, r := range rawText {
		if (i >= start && i < end) || r == '\n' || r == '\r' || r == '\t' {
			b.WriteRune(r)
			continue
		}
		b.WriteByte(' ')
	}
	return b.String()
}

// go-googlesql frees the wasm memory behind its parser and analyzer outputs
// only from finalizers, and the Go GC does not run often enough on its own:
// the wasm heap grows by about 0.4 MB per parse until it passes 2 GiB, where
// go-googlesql panics (https://github.com/goccy/go-googlesql/issues/10).
// Running a GC every parsesPerGC parses keeps the heap at a few hundred MB for
// well under 1% of the parse time.
// https://github.com/kitagry/bqls/issues/805
const parsesPerGC = 100

var parses atomic.Int64

// The count is per parse rather than per ParseFile, because one ParseFile parses
// and analyzes the source again for every fix-up pass.
func (a *Analyzer) parseScript(src string) (*googlesql.ASTScript, error) {
	if parses.Add(1)%parsesPerGC == 0 {
		runtime.GC()
	}
	return ParseScript(src)
}

// ParseScript parses src as a script without analyzing it, so that the AST
// keeps the text as written (declared variables are substituted in ParsedFile.Node).
func ParseScript(src string) (*googlesql.ASTScript, error) {
	// Create a fresh LanguageOptions for parsing to avoid WASM object aliasing
	// issues when the same pointer is used for both parser and analyzer options.
	langOpt, err := newLanguageOptions()
	if err != nil {
		return nil, err
	}
	parserOpts, err := googlesql.NewParserOptions()
	if err != nil {
		return nil, err
	}
	if err := parserOpts.SetLanguageOptions(langOpt); err != nil {
		return nil, err
	}
	errMsgOpts := &googlesql.ErrorMessageOptions{
		Mode:      googlesql.ErrorMessageModeErrorMessageOneLine,
		Stability: googlesql.ErrorMessageStabilityProduction,
	}
	out, err := googlesql.ParseScript(src, parserOpts, errMsgOpts)
	if err != nil {
		return nil, err
	}
	return out.Script()
}

func (a *Analyzer) ParseFile(uri lsp.DocumentURI, src string) ParsedFile {
	fixedSrc, errs, fixOffsets := fixDot(src)
	// Errors are reported against src, but the analysis sees fixedSrc. Each error is
	// converted when it is recorded, because later fix-ups move the text it points at.
	edits := editsOf(fixOffsets)

	var node *googlesql.ASTScript
	var statements []StatementResult
	var catalog *Catalog
	// Statements are re-analyzed on every retry, so only errors whose fix-up was applied
	// (they no longer reproduce in the fixed source) survive a pass; the rest come from the final pass.
	var fixedErrs, passErrs []statementError
	// Every pass analyzes against a fresh catalog, so lookups are shared across passes
	// to fetch each table at most once.
	client := newMemoClient(a.bqClient)
	maxRetries := minRetries
	budgeted := false
	// The state before the statement-level fix-up of the previous pass, which is
	// restored when the fix-up turns the source into a parse error.
	var beforeFix *fixUpCheckpoint
	// Statements whose fix-up was reverted; they are analyzed without fix-ups from then on.
	rejected := make(map[int]bool)
	// The state before `[]` replaced an unknown array of UNNEST in FROM, by statement, which
	// is restored when its alias turns out to be used as something other than INT64.
	unnestFixes := make(map[int]unnestFix)
	// Statements that fix-ups other than substituting declared variables have been applied to,
	// since the dummy value of a variable has its declared type.
	fixedStmts := make(map[int]bool)
	revert := func(c fixUpCheckpoint) {
		fixedSrc = c.fixedSrc
		fixOffsets = fixOffsets[:c.fixOffsets]
		edits = edits[:c.edits]
		fixedErrs = fixedErrs[:c.fixedErrs]
		rejected[c.stmt] = true
	}
	for retry := 0; retry < maxRetries; retry++ {
		// The last pass applies no fix-up, so that it analyzes every statement instead
		// of stopping at the first one it would fix.
		lastPass := retry == maxRetries-1
		statements = make([]StatementResult, 0)
		var err error
		var fo []FixOffset
		passSrc := fixedSrc
		node, err = a.parseScript(fixedSrc)
		checkpoint := beforeFix
		beforeFix = nil
		if err != nil && checkpoint != nil {
			// The source parsed before the fix-up, so the syntax error is bqls's, not the user's.
			// The statement then reports the error the fix-up was meant to recover from,
			// while the statements after it are still fixed up.
			revert(*checkpoint)
			// This pass analyzed nothing, so it does not count against the fix-up budget,
			// but a pass must remain to analyze the restored source even past the limit.
			maxRetries = max(min(maxRetries+1, maxRetriesLimit), retry+2)
			continue
		}
		if err != nil {
			pErr := parseZetaSQLError(fixedSrc, err)
			if strings.Contains(pErr.Msg, "SELECT list must not be empty") {
				fixedSrc, pErr, fo = fixSelectListMustNotBeEmptyStatement(fixedSrc, pErr)
			}
			if strings.Contains(pErr.Msg, "Unexpected end of script") {
				fixedSrc, pErr, fo = fixUnexpectedEndOfScript(fixedSrc, pErr)
				if len(fo) == 0 {
					fixedSrc, fo = fixIncompletePipeOperator(fixedSrc, pErr)
				}
				if len(fo) == 0 {
					// No keyword-based fix worked; try inserting SELECT 1 (handles WITH-clause-only SQL).
					fixedSrc, pErr, fo = fixOnlyWithClauseSyntaxError(fixedSrc, pErr)
				}
			} else if strings.HasSuffix(pErr.Msg, "but got end of script") {
				// e.g. ORDER without BY, or a set operation without its query.
				fixedSrc, pErr, fo = fixUnexpectedEndOfScript(fixedSrc, pErr)
			}
			if len(fo) == 0 && strings.Contains(pErr.Msg, `Syntax error: Expected "(" or "," or keyword SELECT but got end of script`) {
				fixedSrc, pErr, fo = fixOnlyWithClauseSyntaxError(fixedSrc, pErr)
			}
			if len(fo) == 0 {
				fixedSrc, fo = fixIncompletePipeOperator(fixedSrc, pErr)
			}
			if len(fo) == 0 && strings.Contains(pErr.Msg, "A pipe operator cannot follow the WITH clause") {
				fixedSrc, fo = fixPipeOperatorAfterWithClause(fixedSrc, pErr)
			}
			if len(fo) == 0 && strings.HasPrefix(pErr.Msg, "Syntax error: ") {
				fixedSrc, fo = fixMissingSelectListComma(fixedSrc, pErr)
			}
			srcErr := errorToSrc(src, passSrc, edits, pErr)
			// An error where one is already reported is left by a fix-up that deleted
			// what the user has not finished, such as "(SELECT 1 UNION ALL" becoming
			// "(SELECT 1" without its closing parenthesis.
			reported := slices.ContainsFunc(errs, func(e Error) bool { return e.Position == srcErr.Position })
			if !reported && !insideInsertedText(passSrc, edits, positionToByteOffset(passSrc, pErr.Position)) {
				errs = append(errs, srcErr)
			}
			if len(fo) > 0 {
				fixOffsets = append(fixOffsets, fo...)
				edits = append(edits, editsOf(fo)...)
				continue
			}
		}

		if node == nil {
			break
		}
		// Reset only once this pass re-analyzes statements; a pass that stops at a parse error
		// must not drop the previous pass's errors.
		passErrs = nil

		catalog = a.catalog.cloneWithClient(client)

		// Pre-load tables referenced in the SQL from BigQuery
		if err := catalog.PreloadTablesFromAST(node); err != nil {
			// Debug, because this runs on every edit and the cause also
			// appears in the "Table not found" diagnostic.
			a.logger.Debugf("failed to load tables: %v", err)
		}
		if err := catalog.PreloadProceduresFromAST(node); err != nil {
			a.logger.Debugf("failed to load procedures: %v", err)
		}

		stmts := collectStatements(node)
		declarationMap := make(map[string]string)
		if !budgeted {
			// A substitution fixes one reference to a declared variable per pass (#467).
			// An unknown name in a condition that names other columns takes a few passes of its own (#769).
			maxRetries = min(minRetries+countDeclaredVariableReferences(node)+passesPerSubstitutedName*countConditionColumns(node), maxRetriesLimit)
			lastPass = retry == maxRetries-1
			budgeted = true
		}

		// The tables that statements with errors create, whose columns may differ from the
		// user's, by the lowercased name.
		erroneousTables := make(map[string]string)
		for i, s := range stmts {
			kind, _ := s.NodeKind()
			if kind == googlesql.ASTNodeKindAstVariableDeclaration {
				declNode := s.(*googlesql.ASTVariableDeclaration)
				dummyValue, err := a.getDummyValueForDeclarationNode(fixedSrc, declNode, catalog)
				if err != nil {
					a.logger.Debug("failed to get default value for declaration", err)
					continue
				}
				varList, _ := declNode.VariableList()
				if varList != nil {
					n, _ := varList.NumChildren()
					for i := int32(0); i < n; i++ {
						ident, err := varList.IdentifierList(i)
						if err != nil {
							continue
						}
						name, _ := ident.GetAsString()
						declarationMap[strings.ToLower(name)] = dummyValue
					}
				}
				continue
			}

			if kind == googlesql.ASTNodeKindAstCreateFunctionStatement {
				fnNode := s.(*googlesql.ASTCreateFunctionStatement)
				if newFunc, tmpl := a.createFunctionTypes(fnNode, fixedSrc, catalog); newFunc != nil {
					decl, _ := fnNode.FunctionDeclaration()
					if decl != nil {
						pathExpr, _ := decl.Name()
						if pathExpr != nil {
							names, _ := pathExpr.ToIdentifierVector()
							name := strings.Join(names, "")
							catalog.addFunction(name, newFunc, tmpl)
						}
					}
				}
			}

			var output *googlesql.AnalyzerOutput
			var err error
			if isScriptControlStatement(kind) {
				err = a.analyzeScriptStatement(fixedSrc, s, catalog)
			} else {
				output, err = a.AnalyzeStatement(fixedSrc, s, catalog)
			}
			if err == nil {
				if output != nil {
					a.registerCreatedObject(output, catalog)
				}
				setErroneousTable(erroneousTables, catalog, s, fixedStmts[i])
				statements = append(statements, StatementResult{Stmt: s, Output: output})
				continue
			}

			errSrc := fixedSrc
			pErr := parseZetaSQLError(fixedSrc, err)

			unnestFixFor, hasUnnestFix := unnestFixes[i]
			// The elements of `[]` are INT64, which the alias is used against, so the error is bqls's.
			aliasMisused := hasUnnestFix && insideAliasPath(s, positionToByteOffset(fixedSrc, pErr.Position), unnestFixFor.aliases)

			isUnrecognizedNameError := strings.Contains(pErr.Msg, "Unrecognized name: ")
			isNotExistInStructError := strings.Contains(pErr.Msg, "does not exist in STRUCT")
			isNotFoundInsideError := strings.Contains(pErr.Msg, "not found inside")
			isTableNotFoundError := strings.Contains(pErr.Msg, "Table not found: ")
			isProcedureNotFoundError := strings.Contains(pErr.Msg, "Procedure not found: ")
			isEmptyPipeAggregateError := strings.Contains(pErr.Msg, "Pipe AGGREGATE cannot have both an empty aggregate list and an empty GROUP BY")
			isNotBoolClauseError := strings.Contains(pErr.Msg, "clause should return type BOOL")
			isLogicalOperandError := logicalOperandErrorRegex.MatchString(pErr.Msg)
			isNotBoolConditionError := notBoolConditionErrorRegex.MatchString(pErr.Msg)
			isPipeColumnNotFoundError := strings.HasPrefix(pErr.Msg, "Column name in pipe ") && strings.Contains(pErr.Msg, " not found in input table: ")
			isNonNullArgumentError := nonNullArgumentErrorRegex.MatchString(pErr.Msg)
			isOperatorSignatureError := operatorSignatureErrorRegex.MatchString(pErr.Msg)
			isArrayElementsError := arrayElementsErrorRegex.MatchString(pErr.Msg)
			isArithmeticOperandError := isOperatorSignatureError || bitwiseOperatorErrorRegex.MatchString(pErr.Msg) || literalCastErrorRegex.MatchString(pErr.Msg)
			// e.g. Equality is not defined for arguments of type ARRAY<INT64>
			isUndefinedComparisonError := strings.Contains(pErr.Msg, " is not defined for arguments of type ")
			// Wider than isOperatorSignatureError, e.g. the placeholder `1` as the condition of
			// CASE WHEN fails with "No matching signature for operator CASE; all WHEN ...".
			isAnyOperatorSignatureError := strings.HasPrefix(pErr.Msg, "No matching signature for operator ")

			// add information to Error
			switch {
			case isUnrecognizedNameError:
				pErr = addInformationToUnrecognizedNameError(fixedSrc, pErr)
			case isNotExistInStructError:
				pErr = addInformationToNotExistInStructError(fixedSrc, s, pErr)
			case isNotFoundInsideError:
				pErr = addInformationToNotFoundInsideTableError(fixedSrc, s, pErr)
			case isTableNotFoundError:
				ind := strings.Index(pErr.Msg, "Table not found: ")
				table := strings.TrimSpace(pErr.Msg[ind+len("Table not found: "):])
				pErr.TermLength = len(table)
				pErr.IncompleteColumnName = table
				if loadErr := catalog.TableLoadError(table); loadErr != nil {
					pErr.Msg += fmt.Sprintf(" (%v)", loadErr)
				}
			case isProcedureNotFoundError:
				ind := strings.Index(pErr.Msg, "Procedure not found: ")
				procedure := strings.TrimSpace(pErr.Msg[ind+len("Procedure not found: "):])
				if loadErr := catalog.ProcedureLoadError(procedure); loadErr != nil {
					pErr.Msg += fmt.Sprintf(" (%v)", loadErr)
				}
			case isNotBoolClauseError:
				pErr = addInformationToNotBoolClauseError(fixedSrc, s, pErr)
			case isLogicalOperandError:
				pErr = addInformationToLogicalOperandError(fixedSrc, s, pErr)
			case isNotBoolConditionError:
				pErr = addInformationToNotBoolConditionError(pErr)
			case isPipeColumnNotFoundError:
				pErr = addInformationToPipeColumnNotFoundError(fixedSrc, s, pErr)
			}

			// fix src
			srcBeforeFix := fixedSrc
			skipError := false
			// Whether the fix-up substitutes a declared variable, which keeps the column types.
			declarationFix := false
			// The alias of the UNNEST in FROM whose array the fix-up replaces with `[]`.
			unnestAlias := ""
			if isUnrecognizedNameError || isNotExistInStructError || isNotFoundInsideError {
				errTermOffset := positionToByteOffset(fixedSrc, pErr.Position)
				// The span of the unknown name with its field accesses and subscripts, which the fix-ups below replace.
				termStart, termEnd := termStart(fixedSrc, errTermOffset, pErr), errTermOffset+pErr.TermLength
				if termStart >= 0 && termEnd <= len(fixedSrc) {
					termEnd = unknownTermEnd(fixedSrc, termStart, pErr.IncompleteColumnName)
				}
				if defaultVal, ok := declarationMap[strings.ToLower(pErr.IncompleteColumnName)]; isUnrecognizedNameError && ok {
					fixedSrc, fo = fixDeclarationError(fixedSrc, pErr, defaultVal)
					if len(fo) > 0 {
						skipError = true
						declarationFix = true
					}
				} else if isWholeFunctionArgument(s, termStart, termEnd) {
					// NULL coerces to any argument type, whereas `1` or `true` fails to match the signature.
					fixedSrc, fo = fixErrorToExpression(fixedSrc, pErr, "NULL")
				} else if alias, ok := unnestAliasInFrom(s, termStart, termEnd); ok {
					// The rows of the table are unknown, but the rest of the statement is analyzed against none.
					fixedSrc, fo = fixErrorToExpression(fixedSrc, pErr, "[]")
					unnestAlias = alias
				} else if isInUnnestArray(s, termStart, termEnd) {
					// An empty array coerces to an array of any element type.
					fixedSrc, fo = fixErrorToExpression(fixedSrc, pErr, "[]")
				} else {
					switch clause := innermostClause(node, errTermOffset); clause.(type) {
					case *googlesql.ASTSelectList:
						if aliasOnNextLine(fixedSrc, s, termStart, termEnd) {
							// The alias is likely the next column, before which the user is typing without a comma yet.
							fixedSrc, fo = fixErrorToExpression(fixedSrc, pErr, "1,")
						} else if alias, ok := implicitColumnName(fixedSrc, s, termStart, termEnd); ok {
							// The outer query, a later statement reading a created table, or ORDER BY may
							// refer to the column by its name. A created table also needs its columns named.
							fixedSrc, fo = fixErrorToExpression(fixedSrc, pErr, "1 AS "+alias)
						} else {
							fixedSrc, fo = fixErrorToLiteral(fixedSrc, pErr)
						}
					case *googlesql.ASTGroupBy:
						if _, ok := SearchAstNode[*googlesql.ASTPipeAggregate](node, errTermOffset); ok {
							// Pipe AGGREGATE rejects both GROUP BY ordinals and literals.
							fixedSrc, fo = fixErrorToExpression(fixedSrc, pErr, "1+1")
						} else {
							fixedSrc, fo = fixErrorToLiteral(fixedSrc, pErr)
						}
					case *googlesql.ASTOrderBy:
						parent, _ := clause.Parent()
						if call, ok := parent.(*googlesql.ASTFunctionCall); ok {
							fixedSrc, fo = fixErrorToExpression(fixedSrc, pErr, aggregateOrderByPlaceholder(fixedSrc, call))
						} else {
							fixedSrc, fo = fixErrorToLiteral(fixedSrc, pErr)
						}
					case *googlesql.ASTWhereClause, *googlesql.ASTOnClause, *googlesql.ASTHaving, *googlesql.ASTQualify:
						// The passes after this one, the last of which applies no fix-up.
						fixedSrc, fo = fixErrorForWhereStatement(fixedSrc, s, pErr, maxRetries-1-retry)
					}
				}
			}

			if isPipeColumnNotFoundError {
				fixedSrc, fo = fixPipeColumnNotFound(fixedSrc, s, pErr)
			}

			if isEmptyPipeAggregateError {
				fixedSrc, fo = fixIncompletePipeOperator(fixedSrc, pErr)
			}

			if isNonNullArgumentError {
				fixedSrc, fo = fixSubstitutedNullArgument(src, fixedSrc, edits, pErr)
				if len(fo) > 0 {
					// The NULL is the fix-up's, whose error about the unknown name is already reported.
					skipError = true
				}
			}

			// A partially typed name that already matches a non-BOOL column is not "Unrecognized".
			if (isNotBoolClauseError || isLogicalOperandError) && pErr.IncompleteColumnName != "" {
				fixedSrc, fo = fixNotBoolClauseError(fixedSrc, pErr)
			}

			if isOperatorSignatureError && len(fo) == 0 {
				fixedSrc, fo = fixSubstitutedOperatorOperand(src, fixedSrc, edits, s, pErr, declarationMap)
				if len(fo) == 0 {
					fixedSrc, fo = fixSubstitutedStructField(src, fixedSrc, edits, s, pErr, declarationMap)
				}
				if len(fo) > 0 {
					// The placeholder is the fix-up's, whose error about the unknown name is already reported.
					skipError = true
				}
			}

			if isArithmeticOperandError && len(fo) == 0 {
				fixedSrc, fo = fixSubstitutedArithmeticOperand(src, fixedSrc, edits, s, pErr, declarationMap)
				if len(fo) > 0 {
					// The placeholder is the fix-up's, whose error about the unknown name is already reported.
					skipError = true
				}
			}

			if isArrayElementsError {
				fixedSrc, fo = fixSubstitutedArrayElement(src, fixedSrc, edits, s, pErr, declarationMap)
				if len(fo) > 0 {
					// The placeholder is the fix-up's, whose error about the unknown name is already reported.
					skipError = true
				}
			}

			if (isArithmeticOperandError || isUndefinedComparisonError || isAnyOperatorSignatureError) && len(fo) == 0 {
				fixedSrc, fo = fixSubstitutedConditionOperand(src, fixedSrc, edits, s, pErr, declarationMap)
				if len(fo) > 0 {
					// The placeholder is the fix-up's, whose error about the unknown name is already reported.
					skipError = true
				}
			}

			// The INT64 elements of `[]` may also reach the error through a renamed column or
			// a set operation, so an error no fix-up recovers from is taken as bqls's too.
			if hasUnnestFix && !rejected[i] && (aliasMisused || len(fo) == 0) {
				revert(unnestFixFor.checkpoint)
				delete(unnestFixes, i)
				// As for a reverted fix-up that broke the syntax, this pass does not count.
				maxRetries = max(min(maxRetries+1, maxRetriesLimit), retry+2)
				goto retry
			}

			if len(fo) == 0 {
				if table, ok := readsTable(s, erroneousTables, catalog); ok {
					// The error may come from the columns that the fix-ups gave the table, or from the
					// table missing, which the user does not see in this statement.
					pErr = Error{
						Msg:      fmt.Sprintf("bqls could not finish analyzing this statement: it uses %s, created by a statement with errors", table),
						Position: pErr.Position,
						Severity: lsp.Warning,
					}
					isNotBoolConditionError = false
				}
			}

			if (lastPass || rejected[i]) && len(fo) > 0 {
				fixedSrc, fo = srcBeforeFix, nil
				if skipError {
					// The error is not the user's, but the rest of the statement is left unchecked.
					skipError = false
					msg := "bqls could not finish analyzing this statement"
					if !rejected[i] {
						msg = fmt.Sprintf("%s: reached the limit of %d fix-ups", msg, maxRetries)
					}
					pErr = Error{
						Msg:      msg,
						Position: pErr.Position,
						Severity: lsp.Warning,
					}
				}
			}
			if len(fo) == 0 {
				// Also after the last pass or a rejected statement drops its fix-up, which leaves the table uncreated.
				setErroneousTable(erroneousTables, catalog, s, true)
			}
			srcErr := errorToSrc(src, errSrc, edits, pErr)
			if isNotBoolConditionError {
				srcErr = notBoolConditionErrorInSrc(src, srcErr)
			}
			if insideInsertedText(errSrc, edits, positionToByteOffset(errSrc, pErr.Position)) {
				skipError = true
			}
			if !skipError {
				statements = append(statements, StatementResult{Stmt: s, Err: &srcErr})
			}
			if len(fo) > 0 {
				beforeFix = &fixUpCheckpoint{
					stmt:       i,
					fixedSrc:   srcBeforeFix,
					fixOffsets: len(fixOffsets),
					edits:      len(edits),
					fixedErrs:  len(fixedErrs),
				}
				if !declarationFix {
					fixedStmts[i] = true
				}
				if unnestAlias != "" {
					fix, ok := unnestFixes[i]
					if !ok {
						fix.checkpoint = *beforeFix
					}
					fix.aliases = append(fix.aliases, unnestAlias)
					unnestFixes[i] = fix
				}
				if !skipError {
					fixedErrs = append(fixedErrs, statementError{index: i, err: srcErr})
				}
				fixOffsets = append(fixOffsets, fo...)
				edits = append(edits, editsOf(fo)...)
				goto retry
			}
			if !skipError {
				passErrs = append(passErrs, statementError{index: i, err: srcErr})
			}
		}
		break
	retry:
	}

	// Ordering by statement keeps errors in source order even though fixed errors were found in earlier passes.
	stmtErrs := append(fixedErrs, passErrs...)
	sort.SliceStable(stmtErrs, func(i, j int) bool { return stmtErrs[i].index < stmtErrs[j].index })
	for _, e := range stmtErrs {
		errs = append(errs, e.err)
	}

	// Assignments are not statement outputs, so they never enter RNode.
	rnode := make([]*googlesql.AnalyzerOutput, 0, len(statements))
	for _, s := range statements {
		if s.Output != nil {
			rnode = append(rnode, s.Output)
		}
	}

	return ParsedFile{
		URI:        uri,
		Src:        src,
		FixedSrc:   fixedSrc,
		Node:       node,
		RNode:      rnode,
		Statements: statements,
		ParseTree:  bqparser.Parse(fixedSrc),
		FixOffsets: fixOffsets,
		edits:      edits,
		Errors:     errs,
		catalog:    catalog,
	}
}

// fixUpCheckpoint is the state of ParseFile before a fix-up of the stmt-th statement,
// with the slices kept as their lengths, since fix-ups only append to them.
type fixUpCheckpoint struct {
	stmt                         int
	fixedSrc                     string
	fixOffsets, edits, fixedErrs int
}

// unnestFix is the state before the fix-ups that replaced unknown arrays of UNNEST in FROM
// with `[]` in a statement, and the aliases of those UNNEST.
type unnestFix struct {
	checkpoint fixUpCheckpoint
	aliases    []string
}

const (
	minRetries = 10
	// maxRetriesLimit bounds the time spent on a file, as every pass re-analyzes every statement.
	maxRetriesLimit = 100
)

// countConditionColumns counts the columns named in the conditions that name more than one,
// each of which fixErrorForWhereStatement may substitute on its own.
func countConditionColumns(node *googlesql.ASTScript) int {
	count := 0
	Walk(node, func(n googlesql.ASTNode) error { //nolint
		if !isCondition(n) {
			return nil
		}
		if columns := conditionColumns(n); len(columns) > 1 {
			count += len(columns)
		}
		return nil
	})
	return count
}

// countDeclaredVariableReferences counts the identifiers named after a declared variable,
// including the declarations themselves.
func countDeclaredVariableReferences(node *googlesql.ASTScript) int {
	declared := make(map[string]bool)
	Walk(node, func(n googlesql.ASTNode) error { //nolint
		decl, ok := n.(*googlesql.ASTVariableDeclaration)
		if !ok {
			return nil
		}
		varList, _ := decl.VariableList()
		if varList == nil {
			return nil
		}
		num, _ := varList.NumChildren()
		for i := int32(0); i < num; i++ {
			ident, err := varList.IdentifierList(i)
			if err != nil {
				continue
			}
			name, _ := ident.GetAsString()
			declared[strings.ToLower(name)] = true
		}
		return nil
	})
	if len(declared) == 0 {
		return 0
	}
	count := 0
	Walk(node, func(n googlesql.ASTNode) error { //nolint
		ident, ok := n.(*googlesql.ASTIdentifier)
		if !ok {
			return nil
		}
		name, _ := ident.GetAsString()
		if declared[strings.ToLower(name)] {
			count++
		}
		return nil
	})
	return count
}

func editsOf(fixOffsets []FixOffset) []sourceEdit {
	var edits []sourceEdit
	for _, fo := range fixOffsets {
		edits = append(edits, fo.edits...)
	}
	return edits
}

type statementError struct {
	index int
	err   Error
}

// collectStatements walks the ASTScript and collects all statement nodes.
func collectStatements(node *googlesql.ASTScript) []googlesql.ASTStatementNode {
	stmts := make([]googlesql.ASTStatementNode, 0)
	Walk(node, func(n googlesql.ASTNode) error { //nolint
		if n == nil {
			return nil
		}
		isStmt, _ := n.IsStatement()
		if isStmt && !isNestedDMLStatement(n) {
			if sn, ok := n.(googlesql.ASTStatementNode); ok {
				stmts = append(stmts, sn)
			}
		}
		return nil
	})
	return stmts
}

// isNestedDMLStatement reports whether n is a DML inside UPDATE ... SET (...).
// It targets an array column of the outer table, so it is part of the outer
// statement rather than a statement of its own.
func isNestedDMLStatement(n googlesql.ASTNode) bool {
	parent, err := n.Parent()
	if err != nil {
		return false
	}
	_, ok := parent.(*googlesql.ASTUpdateItem)
	return ok
}

// isScriptControlStatement reports whether the statement is a procedural
// script statement. The GoogleSQL resolver rejects these with "Statement not
// supported", although BigQuery accepts them.
func isScriptControlStatement(kind googlesql.ASTNodeKind) bool {
	if isAssignmentStatement(kind) {
		return true
	}
	switch kind {
	case googlesql.ASTNodeKindAstIfStatement,
		googlesql.ASTNodeKindAstCaseStatement,
		googlesql.ASTNodeKindAstBeginEndBlock,
		googlesql.ASTNodeKindAstWhileStatement,
		googlesql.ASTNodeKindAstRepeatStatement,
		googlesql.ASTNodeKindAstForInStatement,
		googlesql.ASTNodeKindAstBreakStatement,
		googlesql.ASTNodeKindAstContinueStatement,
		googlesql.ASTNodeKindAstReturnStatement,
		googlesql.ASTNodeKindAstRaiseStatement:
		return true
	}
	return false
}

// isAssignmentStatement reports whether the statement is a SET of script
// variables or query parameters. SET @@system_variable is excluded because
// the resolver supports it.
func isAssignmentStatement(kind googlesql.ASTNodeKind) bool {
	switch kind {
	case googlesql.ASTNodeKindAstSingleAssignment,
		googlesql.ASTNodeKindAstAssignmentFromStruct,
		googlesql.ASTNodeKindAstParameterAssignment:
		return true
	}
	return false
}

func (a *Analyzer) GetTableMetadataFromPath(ctx context.Context, path string) (*bq.TableMetadata, error) {
	splitNode := strings.Split(path, ".")

	// validate id
	for _, id := range splitNode {
		if id == "" {
			return nil, fmt.Errorf("invalid path: %s", path)
		}
	}

	ref, err := parseTablePath(splitNode, a.bqClient.GetDefaultProject)
	if err != nil {
		return nil, fmt.Errorf("invalid path: %s", path)
	}
	return fetchTableMetadata(ctx, a.bqClient, ref)
}

// createFunctionTypes returns the function declared by node. A function with
// ANY TYPE parameters and without RETURNS is also returned as a
// templatedFunction, whose calls must be resolved with
// analyzeWithTemplatedFunctions.
func (a *Analyzer) createFunctionTypes(node *googlesql.ASTCreateFunctionStatement, sourceFile string, catalog *Catalog) (*googlesql.Function, *templatedFunction) {
	decl, err := node.FunctionDeclaration()
	if err != nil || decl == nil {
		return nil, nil
	}
	params, err := decl.Parameters()
	if err != nil || params == nil {
		return nil, nil
	}

	argTypes := []*googlesql.FunctionArgumentType{}
	argColumns := []functionArgColumn{}
	templated := false
	numParams, _ := params.NumChildren()
	for i := int32(0); i < numParams; i++ {
		param, err := params.ParameterEntries(i)
		if err != nil {
			continue
		}
		typeNode, err := param.Type()
		if err != nil {
			continue
		}
		var typ googlesql.Googlesql_TypeNode
		// ANY TYPE (templated) parameters have no type node.
		if typeNode != nil {
			typ, err = a.analyzeTypeNode(sourceFile, typeNode, catalog)
			if err != nil {
				a.logger.Debug("failed to get type from parameter ", err)
				return nil, nil
			}
		}
		if ident, _ := param.Name(); ident != nil {
			name, _ := ident.GetAsString()
			argColumns = append(argColumns, functionArgColumn{name: name, typ: typ})
		}
		var arg *googlesql.FunctionArgumentType
		if typ == nil {
			templated = true
			arg, err = googlesql.NewFunctionArgumentType4(googlesql.SignatureArgumentKindArgTypeArbitrary, 1)
		} else {
			arg, err = newFixedArgumentType(typ)
		}
		if err != nil {
			return nil, nil
		}
		argTypes = append(argTypes, arg)
	}

	pathExpr, _ := decl.Name()
	name := ""
	if pathExpr != nil {
		names, _ := pathExpr.ToIdentifierVector()
		name = strings.Join(names, "")
	}

	var retType *googlesql.FunctionArgumentType
	var tmpl *templatedFunction
	returnTypeNode, _ := node.ReturnType()
	switch {
	case returnTypeNode != nil:
		typ, err := a.analyzeTypeNode(sourceFile, returnTypeNode, catalog)
		if err != nil {
			a.logger.Debug("failed to get return type ", err)
			return nil, nil
		}
		retType, err = newFixedArgumentType(typ)
		if err != nil {
			return nil, nil
		}
	case templated:
		// The return type depends on the argument types of each call, so it
		// is resolved per call.
		body, err := functionBodyExpression(sourceFile, node)
		if err != nil {
			a.logger.Debug("failed to get function body ", err)
			return nil, nil
		}
		retType, err = googlesql.NewFunctionArgumentType4(googlesql.SignatureArgumentKindArgTypeArbitrary, 1)
		if err != nil {
			return nil, nil
		}
		tmpl = &templatedFunction{name: name, params: argColumns, body: body}
	default:
		// BigQuery infers the return type from the body when RETURNS is omitted.
		body, err := functionBodyExpression(sourceFile, node)
		var typ googlesql.Googlesql_TypeNode
		if err == nil {
			typ, err = a.inferFunctionReturnType(body, argColumns, catalog)
		}
		if err != nil {
			// The body itself is analyzed with the CREATE FUNCTION statement,
			// which reports the cause.
			a.logger.Debug("failed to get return type ", err)
			return nil, nil
		}
		retType, err = newFixedArgumentType(typ)
		if err != nil {
			return nil, nil
		}
	}

	sig, err := googlesql.NewFunctionSignature3(retType, argTypes, 0)
	if err != nil {
		return nil, nil
	}

	newFunc, err := googlesql.NewFunction2([]string{name}, "", googlesql.FunctionEnums_ModeScalar, []*googlesql.FunctionSignature{sig})
	if err != nil {
		return nil, nil
	}
	if tmpl != nil {
		tmpl.fn = newFunc
		tmpl.fallback = sig
	}
	return newFunc, tmpl
}

func newFixedArgumentType(typ googlesql.Googlesql_TypeNode) (*googlesql.FunctionArgumentType, error) {
	opts, err := googlesql.NewFunctionArgumentTypeOptions()
	if err != nil {
		return nil, err
	}
	return googlesql.NewFunctionArgumentType(typ, opts, 1)
}

// getDummyValueForDeclarationNode returns a typed expression that stands in
// for references to the declared variables.
func (a *Analyzer) getDummyValueForDeclarationNode(src string, node *googlesql.ASTVariableDeclaration, catalog *Catalog) (string, error) {
	typeNode, err := node.Type()
	if err != nil {
		return "", err
	}
	if typeNode != nil {
		typeName, err := declaredTypeName(typeNode)
		if err != nil {
			return "", err
		}
		return getDummyValueForTypeName(typeName), nil
	}

	defaultVal, err := node.DefaultValue()
	if err != nil {
		return "", err
	}
	if defaultVal == nil {
		return "", fmt.Errorf("don't support declaration without type or default")
	}
	loc, err := defaultVal.GetParseLocationRange()
	if err != nil {
		return "", err
	}
	start, end := parseLocStart(loc), parseLocEnd(loc)
	if start < 0 || end < start || end > len(src) {
		return "", fmt.Errorf("invalid default value location")
	}
	typeName, err := a.analyzeExpressionTypeName(maskOutside(src, start, end), catalog)
	if err != nil {
		// The default may reference other declared variables, which cannot be
		// resolved on their own. Substituting the expression itself lets the
		// retry loop replace those references in turn.
		return "(" + src[start:end] + ")", nil
	}
	return getDummyValueForTypeName(typeName), nil
}

func (a *Analyzer) analyzeExpressionTypeName(sql string, catalog *Catalog) (string, error) {
	opts, err := a.newAnalyzerOptions(catalog.langOpts, catalog.TypeFactory())
	if err != nil {
		return "", err
	}
	out, err := analyzeWithTemplatedFunctions(a, catalog, func() (*googlesql.AnalyzerOutput, error) {
		return googlesql.AnalyzeExpression(sql, opts, catalog.node(), catalog.TypeFactory())
	})
	if err != nil {
		return "", err
	}
	expr, err := out.ResolvedExpr()
	if err != nil {
		return "", err
	}
	if expr == nil {
		return "", fmt.Errorf("failed to get resolved expression")
	}
	typ, err := expr.Type()
	if err != nil {
		return "", err
	}
	if typ == nil {
		return "", fmt.Errorf("failed to get expression type")
	}
	named, ok := typ.(interface {
		TypeName(mode googlesql.ProductMode) (string, error)
	})
	if !ok {
		return "", fmt.Errorf("not implemented: %T", typ)
	}
	return named.TypeName(googlesql.ProductModeProductExternal)
}

// declaredTypeName renders a declared type with BigQuery-only aliases
// normalized, since GoogleSQL rejects them (e.g. CAST(NULL AS INTEGER)).
func declaredTypeName(node googlesql.ASTTypeNode) (string, error) {
	switch n := node.(type) {
	case *googlesql.ASTSimpleType:
		pathExpr, err := n.TypeName()
		if err != nil || pathExpr == nil {
			return "", fmt.Errorf("failed to get type name")
		}
		names, err := pathExpr.ToIdentifierVector()
		if err != nil || len(names) == 0 {
			return "", fmt.Errorf("failed to get type name identifiers")
		}
		return canonicalTypeName(strings.Join(names, ".")), nil
	case *googlesql.ASTArrayType:
		elem, err := n.ElementType()
		if err != nil || elem == nil {
			return "", fmt.Errorf("failed to get array element type")
		}
		elemName, err := declaredTypeName(elem)
		if err != nil {
			return "", err
		}
		return "ARRAY<" + elemName + ">", nil
	case *googlesql.ASTRangeType:
		elem, err := n.ElementType()
		if err != nil || elem == nil {
			return "", fmt.Errorf("failed to get range element type")
		}
		elemName, err := declaredTypeName(elem)
		if err != nil {
			return "", err
		}
		return "RANGE<" + elemName + ">", nil
	case *googlesql.ASTStructType:
		numChildren, err := n.NumChildren()
		if err != nil {
			return "", err
		}
		var fields []string
		for i := int32(0); i < numChildren; i++ {
			field, err := n.StructFields(i)
			if err != nil || field == nil {
				break
			}
			fieldType, err := field.Type()
			if err != nil || fieldType == nil {
				return "", fmt.Errorf("failed to get struct field type")
			}
			fieldTypeName, err := declaredTypeName(fieldType)
			if err != nil {
				return "", err
			}
			ident, _ := field.Name()
			if ident == nil {
				fields = append(fields, fieldTypeName)
				continue
			}
			name, err := ident.GetAsString()
			if err != nil {
				return "", err
			}
			fields = append(fields, "`"+name+"` "+fieldTypeName)
		}
		return "STRUCT<" + strings.Join(fields, ", ") + ">", nil
	default:
		return "", fmt.Errorf("not implemented: %T", node)
	}
}

func canonicalTypeName(name string) string {
	// Type names are case-insensitive in BigQuery.
	name = strings.ToUpper(name)
	switch name {
	case "INT", "SMALLINT", "INTEGER", "BIGINT", "TINYINT", "BYTEINT":
		return "INT64"
	case "BOOLEAN":
		return "BOOL"
	case "DECIMAL":
		return "NUMERIC"
	case "BIGDECIMAL":
		return "BIGNUMERIC"
	default:
		return name
	}
}

func getDummyValueForTypeName(typeName string) string {
	switch typeName {
	case "BOOL":
		return "TRUE"
	case "INT64":
		return "1"
	case "FLOAT64":
		return "1.0"
	case "NUMERIC":
		return "NUMERIC '1'"
	case "BIGNUMERIC":
		return "BIGNUMERIC '1'"
	case "STRING":
		return "''"
	case "BYTES":
		return "b''"
	case "DATE":
		return "DATE('1970-01-01')"
	case "DATETIME":
		return "DATETIME('1970-01-01 00:00:00')"
	case "TIME":
		return "TIME('00:00:00')"
	case "TIMESTAMP":
		return "TIMESTAMP('1970-01-01 00:00:00')"
	case "INTERVAL":
		return "INTERVAL 0 DAY"
	case "JSON":
		return "JSON 'null'"
	case "GEOGRAPHY":
		return "ST_GEOGPOINT(0, 0)"
	}

	// Whitespace inside the dummy breaks the error recovery that extracts the
	// incomplete column name, e.g. for an unknown struct field `s.b`.
	compact := strings.ReplaceAll(typeName, " ", "/**/")
	if strings.HasPrefix(typeName, "ARRAY<") {
		return compact + "[]"
	}
	return "CAST(NULL/**/AS/**/" + compact + ")"
}

type functionArgColumn struct {
	name string
	typ  googlesql.Googlesql_TypeNode
}

// functionBodyExpression returns the source of the SQL function body.
func functionBodyExpression(src string, node *googlesql.ASTCreateFunctionStatement) (string, error) {
	body, err := node.SqlFunctionBody()
	if err != nil || body == nil {
		return "", fmt.Errorf("no sql function body")
	}
	expr, err := body.Expression()
	if err != nil || expr == nil {
		return "", fmt.Errorf("no sql function body expression")
	}
	loc, err := expr.GetParseLocationRange()
	if err != nil {
		return "", err
	}
	if loc == nil {
		return "", fmt.Errorf("failed to get body location")
	}
	start, end := parseLocStart(loc), parseLocEnd(loc)
	if start < 0 || end <= start || end > len(src) {
		return "", fmt.Errorf("invalid body location")
	}
	return src[start:end], nil
}

// inferFunctionReturnType analyzes the SQL function body with the parameters
// bound to the given types and returns the type of the body.
func (a *Analyzer) inferFunctionReturnType(body string, args []functionArgColumn, catalog *Catalog) (googlesql.Googlesql_TypeNode, error) {
	opts, err := a.newAnalyzerOptions(catalog.langOpts, catalog.TypeFactory())
	if err != nil {
		return nil, err
	}
	for _, arg := range args {
		if err := opts.AddExpressionColumn(arg.name, arg.typ); err != nil {
			return nil, err
		}
	}
	output, err := analyzeWithTemplatedFunctions(a, catalog, func() (*googlesql.AnalyzerOutput, error) {
		return googlesql.AnalyzeExpression(body, opts, catalog.node(), catalog.TypeFactory())
	})
	if err != nil {
		return nil, err
	}
	resolved, err := output.ResolvedExpr()
	if err != nil {
		return nil, err
	}
	if resolved == nil {
		return nil, fmt.Errorf("no resolved body expression")
	}
	return resolved.Type()
}

// analyzeTypeNode resolves a type written in the source with the analyzer
// itself, so that ARRAY and STRUCT types and lower case names resolve exactly
// as BigQuery does.
func (a *Analyzer) analyzeTypeNode(src string, node googlesql.ASTTypeNode, catalog *Catalog) (googlesql.Googlesql_TypeNode, error) {
	// ANY TYPE (templated) parameters have no type node.
	if node == nil {
		return nil, fmt.Errorf("no type node")
	}
	loc, err := node.GetParseLocationRange()
	if err != nil {
		return nil, err
	}
	if loc == nil {
		return nil, fmt.Errorf("failed to get type location")
	}
	start, end := parseLocStart(loc), parseLocEnd(loc)
	if start < 0 || end <= start || end > len(src) {
		return nil, fmt.Errorf("invalid type location")
	}
	opts, err := a.newAnalyzerOptions(catalog.langOpts, catalog.TypeFactory())
	if err != nil {
		return nil, err
	}
	return googlesql.AnalyzeType(src[start:end], opts, catalog.node(), catalog.TypeFactory())
}
