// SPDX-License-Identifier: MIT
pragma solidity ^0.8.24;

/// @notice Minimal subscription-payment contract template.
/// @dev This is a reference scaffold, not audited production code.
interface IERC20 {
    function transferFrom(address from, address to, uint256 value) external returns (bool);
}

contract SubscriptionAccess {
    IERC20 public immutable paymentToken;
    address public immutable treasury;
    address public owner;
    bool public paused;

    uint256 public monthlyPrice;
    mapping(address => uint256) public activeUntil;

    event Paid(address indexed user, uint256 amount, uint256 activeUntil);
    event PriceChanged(uint256 monthlyPrice);
    event Paused(bool paused);

    modifier onlyOwner() {
        require(msg.sender == owner, "not owner");
        _;
    }

    modifier notPaused() {
        require(!paused, "paused");
        _;
    }

    constructor(IERC20 token_, address treasury_, uint256 monthlyPrice_) {
        require(address(token_) != address(0), "token required");
        require(treasury_ != address(0), "treasury required");
        paymentToken = token_;
        treasury = treasury_;
        owner = msg.sender;
        monthlyPrice = monthlyPrice_;
    }

    function pay(uint256 monthsCount) external notPaused {
        require(monthsCount > 0 && monthsCount <= 12, "bad months");
        uint256 amount = monthlyPrice * monthsCount;
        require(paymentToken.transferFrom(msg.sender, treasury, amount), "transfer failed");

        uint256 base = activeUntil[msg.sender] > block.timestamp
            ? activeUntil[msg.sender]
            : block.timestamp;
        activeUntil[msg.sender] = base + monthsCount * 30 days;

        emit Paid(msg.sender, amount, activeUntil[msg.sender]);
    }

    function setMonthlyPrice(uint256 value) external onlyOwner {
        monthlyPrice = value;
        emit PriceChanged(value);
    }

    function setPaused(bool value) external onlyOwner {
        paused = value;
        emit Paused(value);
    }

    function transferOwnership(address nextOwner) external onlyOwner {
        require(nextOwner != address(0), "owner required");
        owner = nextOwner;
    }
}

