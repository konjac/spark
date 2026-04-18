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

lexer grammar KqlBaseLexer;

@members {
  /**
   * When true, parser should throw ParseException for unclosed bracketed comment.
   */
  public boolean has_unclosed_bracketed_comment = false;
}

// Keywords
KQL_WHERE: 'where' ;
KQL_PROJECT: 'project' ;
KQL_PROJECT_AWAY: 'project-away' ;
KQL_PROJECT_RENAME: 'project-rename' ;
KQL_EXTEND: 'extend' ;
KQL_SUMMARIZE: 'summarize' ;
KQL_SORT: 'sort' ;
KQL_ORDER: 'order' ;
KQL_BY: 'by' ;
KQL_ASC: 'asc' ;
KQL_DESC: 'desc' ;
KQL_TAKE: 'take' ;
KQL_LIMIT: 'limit' ;
KQL_TOP: 'top' ;
KQL_COUNT: 'count' ;
KQL_DISTINCT: 'distinct' ;
KQL_JOIN: 'join' ;
KQL_UNION: 'union' ;
KQL_MV_EXPAND: 'mv-expand' ;
KQL_ON: 'on' ;
KQL_KIND: 'kind' ;
KQL_AND: 'and' ;
KQL_OR: 'or' ;
KQL_NOT: 'not' ;
KQL_IN: 'in' ;
KQL_NOT_IN: '!in' ;
KQL_BETWEEN: 'between' ;
KQL_CONTAINS: 'contains' ;
KQL_NOT_CONTAINS: '!contains' ;
KQL_CONTAINS_CS: 'contains_cs' ;
KQL_NOT_CONTAINS_CS: '!contains_cs' ;
KQL_STARTSWITH: 'startswith' ;
KQL_NOT_STARTSWITH: '!startswith' ;
KQL_STARTSWITH_CS: 'startswith_cs' ;
KQL_NOT_STARTSWITH_CS: '!startswith_cs' ;
KQL_ENDSWITH: 'endswith' ;
KQL_NOT_ENDSWITH: '!endswith' ;
KQL_ENDSWITH_CS: 'endswith_cs' ;
KQL_NOT_ENDSWITH_CS: '!endswith_cs' ;
KQL_HAS: 'has' ;
KQL_NOT_HAS: '!has' ;
KQL_HAS_CS: 'has_cs' ;
KQL_NOT_HAS_CS: '!has_cs' ;
KQL_MATCHES: 'matches' ;
KQL_REGEX: 'regex' ;
KQL_TRUE: 'true' ;
KQL_FALSE: 'false' ;
KQL_NULL: 'null' ;
KQL_DATETIME: 'datetime' ;
KQL_TIMESPAN: 'timespan' ;
KQL_INNER: 'inner' ;
KQL_LEFTOUTER: 'leftouter' ;
KQL_RIGHTOUTER: 'rightouter' ;
KQL_FULLOUTER: 'fullouter' ;
KQL_LEFTANTI: 'leftanti' ;
KQL_LEFTSEMI: 'leftsemi' ;
KQL_AS: 'as' ;
KQL_NULLS: 'nulls' ;
KQL_FIRST: 'first' ;
KQL_LAST: 'last' ;

// Symbols
PIPE: '|' ;
COMMA: ',' ;
DOT: '.' ;
LPAREN: '(' ;
RPAREN: ')' ;
LBRACKET: '[' ;
RBRACKET: ']' ;
EQ: '==' ;
ASSIGN: '=' ;
NEQ: '!=' ;
LT: '<' ;
GT: '>' ;
LTE: '<=' ;
GTE: '>=' ;
PLUS: '+' ;
MINUS: '-' ;
STAR: '*' ;
SLASH: '/' ;
PERCENT: '%' ;
TILDE: '~' ;
DOTDOT: '..' ;
DOLLAR_LEFT: '$left.' ;
DOLLAR_RIGHT: '$right.' ;

// Literals
INTEGER_LITERAL: DIGIT+ ;

DECIMAL_LITERAL: DIGIT+ DOT DIGIT*
               | DOT DIGIT+
               ;

REAL_LITERAL: (DIGIT+ DOT DIGIT* | DOT DIGIT+ | DIGIT+) [eE] [+-]? DIGIT+ ;

STRING_LITERAL: '\'' (~['\\] | '\\' .)* '\''
              | '"' (~["\\] | '\\' .)* '"'
              ;

// Identifiers
IDENTIFIER: (LETTER | '_') (LETTER | DIGIT | '_')* ;

QUOTED_IDENTIFIER: '[' ~[\]]+ ']' ;

fragment DIGIT: [0-9] ;
fragment LETTER: [a-zA-Z] ;

// Whitespace and comments
WS: [ \t\r\n]+ -> channel(HIDDEN) ;
LINE_COMMENT: '//' ~[\r\n]* -> channel(HIDDEN) ;
BLOCK_COMMENT: '/*' (BLOCK_COMMENT | .)*? ('*/' | {has_unclosed_bracketed_comment = true;}) -> channel(HIDDEN) ;
