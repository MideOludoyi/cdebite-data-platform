resource "aws_iam_role_policy_attachment" "runner_session_manager" {
  role       = aws_iam_role.runner.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}
