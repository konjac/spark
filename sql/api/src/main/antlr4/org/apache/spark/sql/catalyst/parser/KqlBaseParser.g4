/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

parser grammar KqlBaseParser;

options { tokenVocab = KqlBaseLexer; }

// Entry point
kqlQuery
    : tableRef (PIPE tabularOperator)* EOF
    ;

// Table reference (possibly multi-part: db.table)
tableRef
    : identifierOrKeyword (DOT identifierOrKeyword)*
    ;

// Tabular operators
tabularOperator
    : whereOperator
    | projectOperator
    | projectAwayOperator
    | projectRenameOperator
    | extendOperator
    | summarizeOperator
    | sortOperator
    | takeOperator
    | topOperator
    | countOperator
    | distinctOperator
    | joinOperator
    | unionOperator
    | mvExpandOperator
    ;

// where <predicate>
whereOperator
    : KQL_WHERE expression
    ;

// project <col1> [= <expr>], <col2>, ...
projectOperator
    : KQL_PROJECT namedExpressionList
    ;

// project-away <col1>, <col2>, ...
projectAwayOperator
    : KQL_PROJECT_AWAY identifierList
    ;

// project-rename <newName> = <oldName>, ...
projectRenameOperator
    : KQL_PROJECT_RENAME renameList
    ;

// extend <name> = <expr>, ...
extendOperator
    : KQL_EXTEND namedExpressionList
    ;

// summarize [<name> =] <aggFunc>(...) [, ...] [by <col> [, ...]]
summarizeOperator
    : KQL_SUMMARIZE namedExpressionList (KQL_BY namedExpressionList)?
    ;

// sort by <col> [asc|desc] [nulls first|last] [, ...]
sortOperator
    : (KQL_SORT | KQL_ORDER) KQL_BY sortExpressionList
    ;

// take <n> | limit <n>
takeOperator
    : (KQL_TAKE | KQL_LIMIT) expression
    ;

// top <n> by <expr> [asc|desc]
topOperator
    : KQL_TOP expression KQL_BY sortExpressionList
    ;

// count
countOperator
    : KQL_COUNT
    ;

// distinct
distinctOperator
    : KQL_DISTINCT
    ;

// join [kind=<type>] (<subquery>) on <conditions>
joinOperator
    : KQL_JOIN (KQL_KIND ASSIGN joinKind)? LPAREN joinSource RPAREN KQL_ON joinConditionList
    ;

joinSource
    : tableRef (PIPE tabularOperator)*
    ;

joinKind
    : KQL_INNER
    | KQL_LEFTOUTER
    | KQL_RIGHTOUTER
    | KQL_FULLOUTER
    | KQL_LEFTANTI
    | KQL_LEFTSEMI
    ;

joinConditionList
    : joinCondition (COMMA joinCondition)*
    ;

joinCondition
    : expression
    ;

// union (<subquery>) [, (<subquery>)]
unionOperator
    : KQL_UNION (LPAREN joinSource RPAREN (COMMA LPAREN joinSource RPAREN)*)
    ;

// mv-expand <col>
mvExpandOperator
    : KQL_MV_EXPAND identifierOrKeyword
    ;

// Sort expression: <expr> [asc|desc] [nulls first|last]
sortExpressionList
    : sortExpression (COMMA sortExpression)*
    ;

sortExpression
    : expression sortOrder? nullsOrder?
    ;

sortOrder
    : KQL_ASC
    | KQL_DESC
    ;

nullsOrder
    : KQL_NULLS (KQL_FIRST | KQL_LAST)
    ;

// Named expressions: <name> = <expr>, or just <expr>
namedExpressionList
    : namedExpression (COMMA namedExpression)*
    ;

namedExpression
    : identifierOrKeyword ASSIGN expression  // alias = expr
    | expression
    ;

// Rename list: newName = oldName
renameList
    : renameItem (COMMA renameItem)*
    ;

renameItem
    : identifierOrKeyword ASSIGN identifierOrKeyword
    ;

// Identifier list
identifierList
    : identifierOrKeyword (COMMA identifierOrKeyword)*
    ;

// Expressions (precedence from lowest to highest)
expression
    : orExpression
    ;

orExpression
    : andExpression (KQL_OR andExpression)*
    ;

andExpression
    : notExpression (KQL_AND notExpression)*
    ;

notExpression
    : KQL_NOT notExpression
    | comparisonExpression
    ;

comparisonExpression
    : additiveExpression comparisonOp additiveExpression   # comparison
    | additiveExpression KQL_BETWEEN LPAREN expression DOTDOT expression RPAREN  # betweenExpr
    | additiveExpression KQL_IN LPAREN expressionList RPAREN               # inExpr
    | additiveExpression KQL_NOT_IN LPAREN expressionList RPAREN           # notInExpr
    | additiveExpression KQL_CONTAINS additiveExpression                    # containsExpr
    | additiveExpression KQL_NOT_CONTAINS additiveExpression                # notContainsExpr
    | additiveExpression KQL_CONTAINS_CS additiveExpression                 # containsCsExpr
    | additiveExpression KQL_NOT_CONTAINS_CS additiveExpression             # notContainsCsExpr
    | additiveExpression KQL_STARTSWITH additiveExpression                   # startsWithExpr
    | additiveExpression KQL_NOT_STARTSWITH additiveExpression               # notStartsWithExpr
    | additiveExpression KQL_STARTSWITH_CS additiveExpression                # startsWithCsExpr
    | additiveExpression KQL_NOT_STARTSWITH_CS additiveExpression            # notStartsWithCsExpr
    | additiveExpression KQL_ENDSWITH additiveExpression                     # endsWithExpr
    | additiveExpression KQL_NOT_ENDSWITH additiveExpression                 # notEndsWithExpr
    | additiveExpression KQL_ENDSWITH_CS additiveExpression                  # endsWithCsExpr
    | additiveExpression KQL_NOT_ENDSWITH_CS additiveExpression              # notEndsWithCsExpr
    | additiveExpression KQL_HAS additiveExpression                         # hasExpr
    | additiveExpression KQL_NOT_HAS additiveExpression                     # notHasExpr
    | additiveExpression KQL_HAS_CS additiveExpression                      # hasCsExpr
    | additiveExpression KQL_NOT_HAS_CS additiveExpression                  # notHasCsExpr
    | additiveExpression KQL_MATCHES KQL_REGEX additiveExpression           # matchesRegexExpr
    | additiveExpression                                                    # passThrough
    ;

comparisonOp
    : EQ | NEQ | LT | GT | LTE | GTE
    ;

additiveExpression
    : multiplicativeExpression ((PLUS | MINUS) multiplicativeExpression)*
    ;

multiplicativeExpression
    : unaryExpression ((STAR | SLASH | PERCENT) unaryExpression)*
    ;

unaryExpression
    : MINUS unaryExpression
    | PLUS unaryExpression
    | primaryExpression
    ;

primaryExpression
    : literal                                                        # literalExpr
    | functionCall                                                   # functionCallExpr
    | columnRef                                                      # columnRefExpr
    | LPAREN expression RPAREN                                       # parenExpr
    | primaryExpression LBRACKET expression RBRACKET                 # arrayAccessExpr
    | primaryExpression DOT identifierOrKeyword                      # dotAccessExpr
    ;

// Function calls
functionCall
    : identifierOrKeyword LPAREN (expression (COMMA expression)*)? RPAREN
    ;

// Column references, including $left.col and $right.col
columnRef
    : DOLLAR_LEFT identifierOrKeyword      # leftColumnRef
    | DOLLAR_RIGHT identifierOrKeyword     # rightColumnRef
    | identifierOrKeyword                  # simpleColumnRef
    ;

// Literals
literal
    : INTEGER_LITERAL        # intLiteral
    | DECIMAL_LITERAL        # decimalLiteral
    | REAL_LITERAL           # realLiteral
    | STRING_LITERAL         # stringLiteral
    | KQL_TRUE               # trueLiteral
    | KQL_FALSE              # falseLiteral
    | KQL_NULL               # nullLiteral
    | KQL_DATETIME LPAREN STRING_LITERAL RPAREN   # datetimeLiteral
    | KQL_TIMESPAN LPAREN STRING_LITERAL RPAREN   # timespanLiteral
    ;

// Expression list
expressionList
    : expression (COMMA expression)*
    ;

// Identifier that can also be a keyword (KQL keywords are context-sensitive)
identifierOrKeyword
    : IDENTIFIER
    | QUOTED_IDENTIFIER
    | KQL_WHERE | KQL_PROJECT | KQL_EXTEND | KQL_SUMMARIZE
    | KQL_SORT | KQL_ORDER | KQL_BY | KQL_ASC | KQL_DESC
    | KQL_TAKE | KQL_LIMIT | KQL_TOP | KQL_COUNT | KQL_DISTINCT
    | KQL_JOIN | KQL_UNION | KQL_ON | KQL_KIND
    | KQL_AND | KQL_OR | KQL_NOT
    | KQL_IN | KQL_BETWEEN | KQL_CONTAINS | KQL_STARTSWITH | KQL_ENDSWITH
    | KQL_HAS | KQL_MATCHES | KQL_REGEX
    | KQL_TRUE | KQL_FALSE | KQL_NULL
    | KQL_DATETIME | KQL_TIMESPAN
    | KQL_INNER | KQL_LEFTOUTER | KQL_RIGHTOUTER | KQL_FULLOUTER
    | KQL_LEFTANTI | KQL_LEFTSEMI
    | KQL_AS | KQL_NULLS | KQL_FIRST | KQL_LAST
    ;
