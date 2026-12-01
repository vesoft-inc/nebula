# Copyright (c) 2021 vesoft inc. All rights reserved.
#
# This source code is licensed under Apache 2.0 License.
Feature: Mathematical function Expression

  Background:
    Given a graph with space named "nba"

  Scenario: bit functions
    When executing query:
      """
      return bit_and(5,bit_xor(4,bit_or(1,2))) as basic_test
      """
    Then the result should be, in any order:
      | basic_test |
      | 5          |
    When executing query:
      """
      return [bit_and(5,null),bit_or(5,null),bit_xor(5,null)] as null_test
      """
    Then the result should be, in any order:
      | null_test        |
      | [NULL,NULL,NULL] |
    When executing query:
      """
      return [bit_and(5,true),bit_or(2,1.3),bit_xor("5",1)] as error_test
      """
    Then a SemanticError should be raised at runtime: Type error `bit_and(5,true)'

  Scenario: abs integer overflow
    When executing query:
      """
      YIELD abs(-9223372036854775807 - 1) AS v
      """
    Then a SemanticError should be raised at runtime: result of abs(-9223372036854775808) cannot be represented as an integer
