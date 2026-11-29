# R310 · SQL92 类型比较修正与矩阵

> 日期：2026-11-30  
> 结果：修复“数字属性与字符串字面量比较被当成字符串比较”的问题；补充 SQL92 覆盖矩阵。

---

## 1. 问题

```text
price = 150（数字属性）
price < 'abc'
```

原实现两边无法同时解析为数字时回退字符串比较，导致：

```text
"150" < "abc" => true
```

类型不匹配应返回 false。

## 2. 修复

- `compare_eq` / `compare_op` / `compare_between`：
  - 两边都是数字：数值比较；
  - 两边都不是数字：字符串比较；
  - 一边数字一边非数字：false。

## 3. 测试矩阵

新增 `sql92_matrix`：

```text
NOT BETWEEN / IN / NOT
双重 NOT
大小写关键字
括号优先级
<> 与 !=
单引号转义 'O''Brien'
数字 vs 非数字 => false
missing = 'x' => false
```

```text
workspace: 110 项通过
cargo fmt / clippy: 通过
```

## 4. 边界

- RocketMQ SQL92 本身不定义 LIKE；
- 未做布尔三值逻辑（NULL 传播）；
- 属性仍是字符串，类型由比较时推断。

## 5. 质量门禁

```text
cargo fmt / clippy / test  通过（110 项）
```
